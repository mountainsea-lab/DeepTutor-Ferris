//! Phase 1 native Rust routes wired ahead of the Python fallback proxy,
//! with `rust-anything` kill switches (`RUST_ANYTHING_UNIT_<NAME>=original`)
//! and CORS parity matching `deeptutor/api/main.py::_build_cors_settings`.

use axum::Router;
use axum::extract::{FromRef, FromRequest, Multipart, Path, Query, Request, State};
use axum::http::{HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{delete, get, patch, post, put};
use deeptutor_auth::{AuthService, AuthUser, LearningUser};
use deeptutor_core_routes::auth_routes::{
    LoginPayload, RegisterPayload, auth_status_handler, is_first_user_handler, login_handler,
    logout_handler, register_handler,
};
use deeptutor_core_routes::co_writer_routes::{
    CreateDocumentPayload, ExportDocxPayload, create_document_handler, delete_document_handler,
    export_docx_handler, get_document_handler, import_docx_handler, list_documents_handler,
    update_document_handler,
};
use deeptutor_core_routes::dashboard_calendar_routes::{
    CalendarRangeQuery, CalendarSearchQuery, CreateCalendarEventPayload, CreateCalendarPayload,
    CreateTaskCardPayload, DashboardRecentQuery, ExportIcsQuery, LinkStatusPayload,
    LinkTasksPayload, TaskStatusColors, UpdateCalendarPayload, WorkspaceQuery,
    calendar_create_calendar_handler, calendar_create_event_handler,
    calendar_delete_calendar_handler, calendar_delete_event_handler, calendar_export_ics_handler,
    calendar_layers_handler, calendar_list_calendars_handler, calendar_list_events_handler,
    calendar_patch_calendar_handler, calendar_patch_event_handler, calendar_search_handler,
    calendar_stream_sse_handler, calendar_task_blocks_handler, calendar_undo_handler,
    create_task_card_handler, dashboard_learning_index_handler, dashboard_recent_handler,
    dashboard_source_library_handler, dashboard_suggestions_handler,
    dashboard_suggestions_refresh_handler, get_task_board_handler,
    patch_task_board_session_status_handler, patch_task_card_handler,
    put_task_board_colors_handler, put_task_board_session_links_handler,
    task_board_events_sse_handler, workspace_registrations_handler,
};
use deeptutor_core_routes::imports::{
    ChatHistoryImportPayload, ListImportsQuery, list_imported_chat_history_handler,
    post_import_chat_history_handler,
};
use deeptutor_core_routes::kb_routes::{
    CreateKbFolderPayload, DeleteKbBodyPayload, KbSearchPayload, create_kb_folder_handler,
    create_kb_multipart_handler, delete_kb_file_handler, delete_kb_handler,
    get_all_kb_configs_handler, get_default_kb_handler, get_kb_config_handler,
    get_kb_detail_handler, kb_health_handler, list_kb_files_handler, list_kbs_handler,
    put_kb_config_handler, search_kb_handler, set_default_kb_handler, upload_kb_files_handler,
};
use deeptutor_core_routes::learning_journal_routes::get_learning_journal_handler;
use deeptutor_core_routes::learning_reading_routes::{
    CreateReadingWorkspacePayload, list_visualizers_handler, mastery_progress_get_handler,
    mastery_progress_list_handler, mastery_reading_records_handler, mastery_topics_index_handler,
    mastery_topics_list_handler, reading_create_workspace_handler,
    reading_delete_workspace_handler, reading_get_workspace_handler,
    reading_list_materials_handler, reading_list_workspaces_handler,
    reading_patch_workspace_handler, reading_supported_formats_handler,
    reading_workspaces_index_handler,
};
use deeptutor_core_routes::marginnote4_routes::{
    PairDevicePayload, SyncObjectsPayload, heartbeat_handler, list_devices_handler,
    pair_device_handler, revoke_device_handler, status_handler as mn4_status_handler,
    sync_objects_handler,
};
use deeptutor_core_routes::memory_routes::{
    MemoryDocWritePayload, MemoryTraceQuery, clear_memory_trace_day_handler,
    clear_memory_trace_handler, delete_memory_entry_handler, get_memory_doc_handler,
    get_memory_overview_handler, get_memory_trace_handler, list_memory_backups_handler,
    put_memory_doc_handler, reset_memory_doc_handler, resolve_memory_entry_handler,
};
use deeptutor_core_routes::notebook_routes::{
    AddRecordPayload, CreateNotebookPayload, LocateRecordQuery, MoveRecordPayload,
    UpdateNotebookPayload, add_record_handler, copy_record_handler, create_notebook_handler,
    delete_notebook_handler, export_notebook_handler, get_notebook_handler, list_notebooks_handler,
    locate_record_handler, move_record_handler, notebook_health_handler,
    notebook_statistics_handler, remove_record_handler, update_notebook_handler,
    update_record_handler,
};
use deeptutor_core_routes::partner_routes::{
    CreatePartnerPayload, PartnerSoulPutPayload, SoulCreatePayload, SoulUpdatePayload,
    create_partner_handler, create_soul_handler, delete_partner_handler, delete_soul_handler,
    get_partner_handler, get_partner_soul_handler, get_soul_handler, list_partners_handler,
    list_souls_handler, partner_channels_schema_handler, patch_partner_handler,
    put_partner_soul_handler, update_soul_handler,
};
use deeptutor_core_routes::question_notebook_routes::{
    BulkCategoryPayload, CategoryAddPayload, CategoryNamePayload, ListEntriesQuery,
    LookupEntryQuery, UpdateEntryPayload, UpsertEntryPayload, add_entry_to_category_handler,
    bulk_link_entries_handler, create_category_handler, delete_category_handler,
    delete_entry_handler, entry_has_answer_images, get_entry_handler, list_categories_handler,
    list_entries_handler, lookup_entry_handler, materials_handler,
    remove_entry_from_category_handler, rename_category_handler, stats_handler,
    update_entry_handler, upsert_entry_handler,
};
use deeptutor_core_routes::sessions::{
    BranchSelectionPayload, ListSessionsQuery, MessageEventsQuery, PaginationQuery,
    SearchSessionsQuery, SessionRenamePayload, SessionReplyLanguagePayload,
    delete_turn_by_message_handler, get_message_events_handler, get_session_handler,
    get_session_organization_handler, list_sessions_handler, purge_session_handler,
    recycle_bin_handler, rename_session_handler, restore_session_handler, search_sessions_handler,
    session_capabilities_handler, snapshot_delete_targets, soft_delete_targets_handler,
    update_branch_selection_handler, update_reply_language_handler,
    update_session_organization_handler,
};
use deeptutor_core_routes::settings_routes::{
    CatalogUpdatePayload, ChatAttachmentsUpdatePayload, ChatResponseTimeoutPayload,
    EnabledToolsPayload, LanguageUpdatePayload, NetworkSettingsUpdatePayload,
    SidebarDescriptionPayload, SidebarNavOrderPayload, ThemeUpdatePayload, VoiceAutoplayPayload,
    VoiceMathSpeakPayload, WebFetchSettingsUpdatePayload, get_catalog_handler,
    get_chat_attachments_handler, get_display_handler, get_network_settings_handler,
    get_public_ui_handler, get_sidebar_handler, get_themes_handler, get_tour_status_handler,
    get_web_fetch_settings_handler, post_reset_settings_handler, post_tour_reopen_handler,
    put_catalog_handler, put_chat_attachments_handler, put_chat_response_timeout_handler,
    put_enabled_tools_handler, put_language_handler, put_network_settings_handler,
    put_sidebar_description_handler, put_sidebar_nav_order_handler, put_theme_handler,
    put_ui_handler, put_voice_autoplay_handler, put_voice_math_speak_handler,
    put_web_fetch_settings_handler,
};
use deeptutor_core_routes::subagent_routes::{
    ConnectSubagentPayload, SubagentSettingsUpdatePayload, create_subagent_connection_handler,
    delete_subagent_connection_handler, detect_subagents_handler, get_subagent_settings_handler,
    list_subagent_connections_handler, put_subagent_settings_handler,
};
use deeptutor_core_routes::workbench_routes::{
    CreatePersonaPayload, CreateSkillPayload, CreateTagPayload, RenameTagPayload,
    UpdatePersonaPayload, UpdateSkillPayload, create_persona_handler, delete_persona_handler,
    get_persona_handler, list_builtin_tools_handler, list_personas_handler,
    list_registered_capabilities_handler, mcp_delete_server_handler, mcp_get_settings_handler,
    mcp_put_settings_handler, mcp_upsert_server_handler, skills_create_handler,
    skills_create_tag_handler, skills_delete_handler, skills_delete_tag_handler,
    skills_get_handler, skills_list_handler, skills_list_tags_handler, skills_rename_tag_handler,
    skills_update_handler, update_persona_handler,
};
use deeptutor_core_routes::{
    CoreRoutesState, health_live_handler, health_ready_response, list_modules_handler,
    root_handler, system_memory_handler, system_update_job_handler,
};
use deeptutor_media::MediaError;
use deeptutor_media::edge_tts::{EDGE_DEFAULT_VOICE, synthesize_edge_mp3};
use deeptutor_runtime::TurnCoordinator;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::original::{self, Original};
use crate::security_guard::SecurityGuardState;
use crate::ws_unified;

#[derive(Clone)]
pub struct AppState {
    pub original: Original,
    pub core: CoreRoutesState,
    pub coordinator: TurnCoordinator,
    pub security_guard: SecurityGuardState,
}

impl FromRef<AppState> for Original {
    fn from_ref(state: &AppState) -> Self {
        state.original.clone()
    }
}

impl FromRef<AppState> for CoreRoutesState {
    fn from_ref(state: &AppState) -> Self {
        state.core.clone()
    }
}

impl FromRef<AppState> for AuthService {
    fn from_ref(state: &AppState) -> Self {
        state.core.auth.clone()
    }
}

/// Checks `RUST_ANYTHING_UNIT_<UNIT>=original`, matching `rust-anything app wire`'s kill switch.
pub fn unit_killed_to_original(unit_env_suffix: &str) -> bool {
    let key = format!("RUST_ANYTHING_UNIT_{unit_env_suffix}");
    std::env::var(&key).is_ok_and(|v| v.trim().eq_ignore_ascii_case("original"))
}

pub fn active_native_routes() -> Vec<&'static str> {
    let mut routes = Vec::new();
    if !unit_killed_to_original("CORE_HEALTH") {
        routes.extend([
            "GET /",
            "GET /health",
            "GET /health/live",
            "GET /health/ready",
        ]);
    }
    if !unit_killed_to_original("MODULES") {
        routes.push("GET /api/modules");
    }
    if !unit_killed_to_original("SYSTEM_CORE") {
        routes.extend(["GET /api/system/memory", "GET /api/system/update/job"]);
    }
    if !unit_killed_to_original("SESSIONS") {
        routes.extend([
            "GET /api/sessions/capabilities",
            "GET /api/sessions",
            "GET /api/sessions/search",
            "GET /api/sessions/recycle-bin",
            "GET /api/sessions/{session_id}",
            "PATCH /api/sessions/{session_id}",
            "DELETE /api/sessions/{session_id}",
            "GET /api/sessions/{session_id}/organization",
            "PATCH /api/sessions/{session_id}/organization",
            "PATCH /api/sessions/{session_id}/reply-language",
            "GET /api/sessions/{session_id}/messages/{message_id}/events",
            "DELETE /api/sessions/{session_id}/messages/{message_id}",
            "PUT /api/sessions/{session_id}/branch-selection",
            "POST /api/sessions/{session_id}/restore",
            "DELETE /api/sessions/{session_id}/purge",
        ]);
    }
    if !unit_killed_to_original("IMPORTS") {
        routes.extend([
            "GET /api/imports/chat-history",
            "POST /api/imports/chat-history",
        ]);
    }
    if !unit_killed_to_original("MEMORY") {
        routes.extend([
            "GET /api/memory/overview",
            "GET /api/memory/resolve_entry/{entry_id}",
            "GET /api/memory/backup",
            "GET /api/memory/doc/{layer}/{key}",
            "PUT /api/memory/doc/{layer}/{key}",
            "DELETE /api/memory/doc/{layer}/{key}/entry/{entry_id}",
            "POST /api/memory/doc/{layer}/{key}/reset",
            "GET /api/memory/trace/{surface}",
            "DELETE /api/memory/trace/{surface}",
            "DELETE /api/memory/trace/{surface}/day/{day}",
        ]);
    }
    if !unit_killed_to_original("NOTEBOOKS") {
        routes.extend([
            "GET /api/notebooks/health",
            "GET /api/notebooks",
            "GET /api/notebooks/statistics",
            "POST /api/notebooks",
            "GET /api/notebooks/{notebook_id}",
            "PUT /api/notebooks/{notebook_id}",
            "DELETE /api/notebooks/{notebook_id}",
            "POST /api/notebooks/actions/add-record",
            "DELETE /api/notebooks/{notebook_id}/records/{record_id}",
            "GET /api/notebooks/records/{record_id}/location",
            "PUT /api/notebooks/{notebook_id}/records/{record_id}",
            "POST /api/notebooks/{notebook_id}/records/{record_id}/actions/copy",
            "POST /api/notebooks/{notebook_id}/records/{record_id}/actions/move",
            "GET /api/notebooks/{notebook_id}/export",
        ]);
    }
    if !unit_killed_to_original("SETTINGS_UI") {
        routes.extend([
            "GET /api/settings/ui",
            "PUT /api/settings/ui",
            "GET /api/settings/display",
            "GET /api/settings/themes",
            "PUT /api/settings/theme",
            "PUT /api/settings/language",
            "PUT /api/settings/voice-autoplay",
            "PUT /api/settings/voice-math-speak",
            "PUT /api/settings/chat-response-timeout",
            "GET /api/settings/sidebar",
            "PUT /api/settings/sidebar/description",
            "PUT /api/settings/sidebar/nav-order",
            "PUT /api/settings/enabled-tools",
            "POST /api/settings/reset",
            "GET /api/settings/chat-attachments",
            "PUT /api/settings/chat-attachments",
            "GET /api/settings/network",
            "PUT /api/settings/network",
            "GET /api/settings/tour/status",
            "POST /api/settings/tour/reopen",
        ]);
    }
    if !unit_killed_to_original("AUTH") {
        routes.extend([
            "GET /api/auth/status",
            "GET /api/auth/is_first_user",
            "POST /api/auth/login",
            "POST /api/auth/register",
            "POST /api/auth/logout",
        ]);
    }
    if !unit_killed_to_original("LEARNING_JOURNAL") {
        routes.push("GET /api/learning-journal");
    }
    if !unit_killed_to_original("VOICE_EDGE") {
        routes.push("POST /api/voice/tts");
    }
    if !unit_killed_to_original("SETTINGS_CATALOG") {
        routes.extend([
            "GET /api/settings/catalog",
            "PUT /api/settings/catalog",
            "GET /api/settings/web-fetch",
            "PUT /api/settings/web-fetch",
        ]);
    }
    if !unit_killed_to_original("MARGINNOTE4") {
        routes.extend([
            "POST /api/marginnote4/pair",
            "GET /api/marginnote4/devices",
            "DELETE /api/marginnote4/devices/{device_id}",
            "GET /api/marginnote4/status",
            "POST /api/marginnote4/sync",
            "POST /api/marginnote4/heartbeat",
        ]);
    }
    if !unit_killed_to_original("KB") {
        routes.extend([
            "GET /api/knowledge-bases/health",
            "GET /api/knowledge-bases/configs",
            "GET /api/knowledge-bases/{kb_name}/config",
            "PUT /api/knowledge-bases/{kb_name}/config",
            "GET /api/knowledge-bases/default",
            "PUT /api/knowledge-bases/default/{kb_name}",
            "GET /api/knowledge-bases",
            "POST /api/knowledge-bases",
            "GET /api/knowledge-bases/{kb_name}",
            "DELETE /api/knowledge-bases/{kb_name}",
            "POST /api/knowledge-bases/delete",
            "GET /api/knowledge-bases/{kb_name}/files",
            "POST /api/knowledge-bases/{kb_name}/folders",
            "POST /api/knowledge-bases/{kb_name}/upload",
            "DELETE /api/knowledge-bases/{kb_name}/files/{*filename}",
            "POST /api/knowledge-bases/{kb_name}/search",
        ]);
    }
    if !unit_killed_to_original("SUBAGENTS") {
        routes.extend([
            "GET /api/subagents/detect",
            "GET /api/subagents/settings",
            "PUT /api/subagents/settings",
            "GET /api/subagents/connections",
            "POST /api/subagents/connections",
            "DELETE /api/subagents/connections/{name}",
        ]);
    }
    if !unit_killed_to_original("PARTNERS") {
        routes.extend([
            "GET /api/partners/channels/schema",
            "GET /api/partners/souls",
            "POST /api/partners/souls",
            "GET /api/partners/souls/{soul_id}",
            "PUT /api/partners/souls/{soul_id}",
            "DELETE /api/partners/souls/{soul_id}",
            "GET /api/partners",
            "POST /api/partners",
            "GET /api/partners/{partner_id}",
            "PATCH /api/partners/{partner_id}",
            "DELETE /api/partners/{partner_id}",
            "GET /api/partners/{partner_id}/soul",
            "PUT /api/partners/{partner_id}/soul",
        ]);
    }
    if !unit_killed_to_original("CO_WRITER") {
        routes.extend([
            "GET /api/documents",
            "POST /api/documents",
            "GET /api/documents/{doc_id}",
            "PUT /api/documents/{doc_id}",
            "DELETE /api/documents/{doc_id}",
            "POST /api/documents/export/docx",
            "POST /api/documents/import/docx",
        ]);
    }
    if !unit_killed_to_original("MASTERY") {
        routes.extend([
            "GET /api/mastery-paths/topics/index",
            "GET /api/mastery-paths/topics",
            "GET /api/mastery-paths/progress",
            "GET /api/mastery-paths/progress/{book_id}",
            "GET /api/mastery-paths/reading/records",
        ]);
    }
    if !unit_killed_to_original("READING") {
        routes.extend([
            "GET /api/reading/supported-formats",
            "GET /api/reading/workspaces/index",
            "GET /api/reading/workspaces",
            "POST /api/reading/workspaces",
            "GET /api/reading/workspaces/{workspace_id}",
            "PATCH /api/reading/workspaces/{workspace_id}",
            "DELETE /api/reading/workspaces/{workspace_id}",
            "GET /api/reading/materials",
        ]);
    }
    if !unit_killed_to_original("VISUALIZERS") {
        routes.push("GET /api/visualizers/list");
    }
    if !unit_killed_to_original("WORKBENCH") {
        routes.extend([
            "GET /api/capabilities/registered",
            "GET /api/tools",
            "GET /api/plugins/catalog",
            "GET /api/plugins/state",
            "GET /api/plugins/extensions",
            "GET /api/personas",
            "POST /api/personas",
            "GET /api/personas/{name}",
            "PUT /api/personas/{name}",
            "DELETE /api/personas/{name}",
            "GET /api/skills/tags/list",
            "POST /api/skills/tags/create",
            "PUT /api/skills/tags/{tag}",
            "DELETE /api/skills/tags/{tag}",
            "GET /api/skills/list",
            "POST /api/skills/create",
            "GET /api/skills/{name}",
            "PUT /api/skills/{name}",
            "DELETE /api/skills/{name}",
            "GET /api/settings/mcp",
            "PUT /api/settings/mcp",
            "PUT /api/settings/mcp/servers/{name}",
            "DELETE /api/settings/mcp/servers/{name}",
        ]);
    }
    if !unit_killed_to_original("DASHBOARD") {
        routes.extend([
            "GET /api/dashboard/recent",
            "GET /api/dashboard/suggestions",
            "POST /api/dashboard/suggestions/refresh",
            "GET /api/dashboard/learning-index",
            "GET /api/dashboard/source-library/{kind}",
        ]);
    }
    if !unit_killed_to_original("TASK_BOARD") {
        routes.extend([
            "GET /api/task-board",
            "GET /api/task-board/events",
            "POST /api/task-board/cards",
            "PATCH /api/task-board/cards/{card_id}",
            "PUT /api/task-board/colors",
            "PUT /api/task-board/sessions/{session_id}",
            "PATCH /api/task-board/sessions/{session_id}/status",
        ]);
    }
    if !unit_killed_to_original("CALENDAR") {
        routes.extend([
            "GET /api/calendar/calendars",
            "POST /api/calendar/calendars",
            "PATCH /api/calendar/calendars/{id}",
            "DELETE /api/calendar/calendars/{id}",
            "GET /api/calendar/events",
            "POST /api/calendar/events",
            "PATCH /api/calendar/events/{id}",
            "DELETE /api/calendar/events/{id}",
            "POST /api/calendar/undo/{token}",
            "GET /api/calendar/search",
            "GET /api/calendar/layers",
            "GET /api/calendar/export.ics",
            "GET /api/calendar/stream",
            "GET /api/calendar/task-blocks",
        ]);
    }
    if !unit_killed_to_original("WORKSPACE") {
        routes.push("GET /api/settings/workspace/registrations");
    }
    if !unit_killed_to_original("QUESTION_NOTEBOOK") {
        routes.extend([
            "GET /api/question-notebook/stats",
            "GET /api/question-notebook/materials",
            "GET /api/question-notebook/categories",
            "POST /api/question-notebook/categories",
            "PATCH /api/question-notebook/categories/{category_id}",
            "DELETE /api/question-notebook/categories/{category_id}",
            "GET /api/question-notebook/entries",
            "POST /api/question-notebook/entries/upsert",
            "GET /api/question-notebook/entries/lookup/by-question",
            "GET /api/question-notebook/entries/{entry_id}",
            "PATCH /api/question-notebook/entries/{entry_id}",
            "DELETE /api/question-notebook/entries/{entry_id}",
            "POST /api/question-notebook/entries/categories/bulk",
            "POST /api/question-notebook/entries/{entry_id}/categories",
            "DELETE /api/question-notebook/entries/{entry_id}/categories/{category_id}",
        ]);
    }
    if !unit_killed_to_original("UNIFIED_WS") {
        routes.push("WS /ws");
    }
    routes.extend(crate::phase5a_routes::active_routes());
    routes.extend(crate::phase5b_routes::active_routes());
    routes.extend(crate::phase5c_routes::active_routes());
    routes.extend(crate::phase5d_routes::active_routes());
    routes.extend(crate::phase5e_routes::active_routes());
    routes.extend(crate::phase6a_routes::active_routes());
    routes
}

/// Forwards unmatched HTTP methods on partially-migrated paths (e.g. `DELETE /api/sessions/{id}`)
/// straight to the Python upstream instead of returning `405 Method Not Allowed`.
pub(crate) async fn proxy_unported_method(State(state): State<AppState>, req: Request) -> Response {
    original::proxy(State(state.original), req).await
}

/// Returns `true` when a `/api/sessions` request requires a store/scope not yet migrated to Rust
/// (kill switch, PocketBase external store, or a non-general content workspace scope).
fn should_fallback_sessions(state: &AppState, req: &Request) -> bool {
    if unit_killed_to_original("SESSIONS") || state.core.auth.pocketbase_enabled() {
        return true;
    }
    let has_ws_header = req
        .headers()
        .get("x-deeptutor-workspace")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| !v.trim().is_empty());
    let has_ws_query = req.uri().query().is_some_and(|q| {
        q.split('&').any(|pair| {
            pair.strip_prefix("dt_workspace=")
                .is_some_and(|v| !v.trim().is_empty())
        })
    });
    has_ws_header || has_ws_query
}

async fn route_root(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("CORE_HEALTH") {
        return original::proxy(State(state.original), req).await;
    }
    root_handler().await.into_response()
}

async fn route_health_live(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("CORE_HEALTH") {
        return original::proxy(State(state.original), req).await;
    }
    health_live_handler().await.into_response()
}

async fn route_health_ready(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("CORE_HEALTH") {
        return original::proxy(State(state.original), req).await;
    }
    health_ready_response(true, None)
}

async fn route_modules(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("MODULES") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => AuthUser(u),
        Err(rej) => return rej.into_response(),
    };
    list_modules_handler(user, State(state.core))
        .await
        .into_response()
}

async fn route_system_memory(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SYSTEM_CORE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => LearningUser(u),
        Err(rej) => return rej.into_response(),
    };
    system_memory_handler(user).await.into_response()
}

async fn route_system_update_job(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SYSTEM_CORE") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => LearningUser(u),
        Err(rej) => return rej.into_response(),
    };
    system_update_job_handler(user, State(state.core))
        .await
        .into_response()
}

// ── Phase 1.4 Native /api/sessions handlers ─────────────────────────

async fn route_sessions_capabilities(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    session_capabilities_handler().await.into_response()
}

async fn route_list_sessions(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let Ok(Query(query)) = Query::<ListSessionsQuery>::try_from_uri(req.uri()) else {
        return original::proxy(State(state.original), req).await;
    };
    if query.all_workspaces && state.original.mode_label() != "standalone_rust" {
        // Cross-workspace account archive index still resides in Python workspace navigation.
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    list_sessions_handler(state.core.paths.clone(), user, query).await
}

async fn route_search_sessions(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = match Query::<SearchSessionsQuery>::try_from_uri(req.uri()) {
        Ok(Query(q)) => q,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "detail": format!("{err}") })),
            )
                .into_response();
        }
    };
    search_sessions_handler(state.core.paths.clone(), user, query).await
}

async fn route_recycle_bin(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<PaginationQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or(PaginationQuery {
            limit: 50,
            offset: 0,
        });
    recycle_bin_handler(state.core.paths.clone(), user, query).await
}

async fn route_get_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_session_handler(state.core.paths.clone(), user, session_id).await
}

async fn route_get_session_org(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_session_organization_handler(state.core.paths.clone(), user, session_id).await
}

async fn route_get_message_events(
    State(state): State<AppState>,
    Path((session_id, message_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<MessageEventsQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or(MessageEventsQuery {
            after_seq: 0,
            limit: 500,
        });
    get_message_events_handler(
        state.core.paths.clone(),
        user,
        session_id,
        message_id,
        query,
    )
    .await
}

async fn route_update_branch_selection(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let Ok(bytes) = axum::body::to_bytes(req.into_body(), 2 * 1024 * 1024).await else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "Invalid request body" })),
        )
            .into_response();
    };
    let payload: BranchSelectionPayload = match serde_json::from_slice(&bytes) {
        Ok(p) => p,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "detail": format!("{err}") })),
            )
                .into_response();
        }
    };
    update_branch_selection_handler(state.core.paths.clone(), user, session_id, payload).await
}

async fn route_restore_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    restore_session_handler(state.core.paths.clone(), user, session_id).await
}

async fn route_rename_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: SessionRenamePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    rename_session_handler(state.core.paths.clone(), user, session_id, payload).await
}

async fn route_update_reply_language(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: SessionReplyLanguagePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    update_reply_language_handler(state.core.paths.clone(), user, session_id, payload).await
}

async fn route_patch_session_org(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 2 * 1024 * 1024).await else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "Invalid request body" })),
        )
            .into_response();
    };
    let parsed_map: serde_json::Map<String, serde_json::Value> =
        match serde_json::from_slice(&bytes) {
            Ok(m) => m,
            Err(err) => {
                return (
                    StatusCode::UNPROCESSABLE_ENTITY,
                    Json(json!({ "detail": format!("{err}") })),
                )
                    .into_response();
            }
        };
    // Cross-workspace moves still belong to Python's workspace session_move lease.
    if parsed_map.contains_key("workspace_id") {
        let rebuilt = Request::from_parts(parts, axum::body::Body::from(bytes));
        return original::proxy(State(state.original), rebuilt).await;
    }
    let user = match state.core.auth.authenticate_headers(&parts.headers) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    update_session_organization_handler(state.core.paths.clone(), user, session_id, parsed_map)
        .await
}

async fn route_delete_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let paths_snap = state.core.paths.clone();
    let user_snap = user.clone();
    let sid_snap = session_id.clone();
    let snapshot = tokio::task::spawn_blocking(move || {
        snapshot_delete_targets(&paths_snap, &user_snap, &sid_snap)
    })
    .await;
    let (ordered_targets, active_turns) = match snapshot {
        Ok(Ok(Some(snap))) => (snap.ordered_targets, snap.active_turns),
        Ok(Ok(None)) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Session not found" })),
            )
                .into_response();
        }
        Ok(Err(resp)) => return resp,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("Join error: {e}") })),
            )
                .into_response();
        }
    };

    // If any target has an active turn owned by the Python worker, proxy DELETE to Python
    // so Python cleanly cancels its own turn before deleting.
    let my_owner = state.coordinator.owner_id();
    if active_turns.iter().any(|(_, owner)| owner != my_owner) {
        return original::proxy(State(state.original), req).await;
    }
    for (tid, _) in active_turns {
        if !state.coordinator.cancel_turn_and_wait(&tid).await {
            return (
                StatusCode::CONFLICT,
                Json(json!({
                    "detail": "Active conversation turn could not be stopped before deletion"
                })),
            )
                .into_response();
        }
    }

    soft_delete_targets_handler(state.core.paths.clone(), user, session_id, ordered_targets).await
}

async fn route_purge_session(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    purge_session_handler(state.core.paths.clone(), user, session_id).await
}

async fn route_delete_turn_by_message(
    State(state): State<AppState>,
    Path((session_id, message_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_sessions(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    delete_turn_by_message_handler(state.core.paths.clone(), user, session_id, message_id).await
}

// ── Phase 2.2 Native /api/imports/chat-history handlers ─────────────

fn should_fallback_imports(state: &AppState, req: &Request) -> bool {
    if unit_killed_to_original("IMPORTS") || state.core.auth.pocketbase_enabled() {
        return true;
    }
    let has_ws_header = req
        .headers()
        .get("x-deeptutor-workspace")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| !v.trim().is_empty());
    let has_ws_query = req.uri().query().is_some_and(|q| {
        q.split('&').any(|pair| {
            pair.strip_prefix("dt_workspace=")
                .is_some_and(|v| !v.trim().is_empty())
        })
    });
    has_ws_header || has_ws_query
}

async fn route_post_import_chat_history(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_imports(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    // Chat-history imports can be up to 1000 sessions; allow up to 32 MiB JSON payload.
    let Ok(bytes) = axum::body::to_bytes(req.into_body(), 32 * 1024 * 1024).await else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "Invalid request body" })),
        )
            .into_response();
    };
    let payload: ChatHistoryImportPayload = match serde_json::from_slice(&bytes) {
        Ok(p) => p,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "detail": format!("{err}") })),
            )
                .into_response();
        }
    };
    post_import_chat_history_handler(state.core.paths.clone(), user, payload).await
}

async fn route_get_import_chat_history(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_imports(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<ListImportsQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or(ListImportsQuery {
            limit: 50,
            offset: 0,
        });
    list_imported_chat_history_handler(state.core.paths.clone(), user, query).await
}

// ── Phase 1.3b Native /api/settings handlers ────────────────────────

pub(crate) async fn parse_json_body<T: serde::de::DeserializeOwned>(
    req: Request,
) -> Result<T, Response> {
    let Ok(bytes) = axum::body::to_bytes(req.into_body(), 2 * 1024 * 1024).await else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "Invalid request body" })),
        )
            .into_response());
    };
    serde_json::from_slice(&bytes).map_err(|err| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "detail": format!("{err}") })),
        )
            .into_response()
    })
}

pub(crate) async fn parse_optional_json_body<T: serde::de::DeserializeOwned + Default>(
    req: Request,
) -> Result<T, Response> {
    let Ok(bytes) = axum::body::to_bytes(req.into_body(), 2 * 1024 * 1024).await else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "Invalid request body" })),
        )
            .into_response());
    };
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    serde_json::from_slice(&bytes).map_err(|err| {
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "detail": format!("{err}") })),
        )
            .into_response()
    })
}

async fn route_get_settings_ui(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    get_public_ui_handler(state.core.paths.clone()).await
}

async fn route_put_settings_ui(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let body = match parse_json_body::<serde_json::Value>(req).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    put_ui_handler(state.core.paths.clone(), user, body).await
}

async fn route_get_settings_display(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_display_handler(state.core.paths.clone(), user).await
}

async fn route_get_settings_themes(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    get_themes_handler().await.into_response()
}

async fn route_put_settings_theme(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload = match parse_json_body::<ThemeUpdatePayload>(req).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    put_theme_handler(state.core.paths.clone(), user, payload).await
}

async fn route_put_settings_language(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload = match parse_json_body::<LanguageUpdatePayload>(req).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    put_language_handler(state.core.paths.clone(), user, payload).await
}

async fn route_put_voice_autoplay(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload = match parse_json_body::<VoiceAutoplayPayload>(req).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    put_voice_autoplay_handler(state.core.paths.clone(), user, payload).await
}

async fn route_put_voice_math_speak(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload = match parse_json_body::<VoiceMathSpeakPayload>(req).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    put_voice_math_speak_handler(state.core.paths.clone(), user, payload).await
}

async fn route_put_chat_timeout(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload = match parse_json_body::<ChatResponseTimeoutPayload>(req).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    put_chat_response_timeout_handler(state.core.paths.clone(), user, payload).await
}

async fn route_get_sidebar(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_sidebar_handler(state.core.paths.clone(), user).await
}

async fn route_put_sidebar_desc(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload = match parse_json_body::<SidebarDescriptionPayload>(req).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    put_sidebar_description_handler(state.core.paths.clone(), user, payload).await
}

async fn route_put_sidebar_nav(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload = match parse_json_body::<SidebarNavOrderPayload>(req).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    put_sidebar_nav_order_handler(state.core.paths.clone(), user, payload).await
}

async fn route_put_enabled_tools(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload = match parse_json_body::<EnabledToolsPayload>(req).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    put_enabled_tools_handler(state.core.paths.clone(), user, payload).await
}

async fn route_post_settings_reset(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    post_reset_settings_handler(state.core.paths.clone(), user).await
}

async fn route_get_chat_attachments(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    get_chat_attachments_handler(state.core.settings.clone())
        .await
        .into_response()
}

async fn route_put_chat_attachments(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload = match parse_json_body::<ChatAttachmentsUpdatePayload>(req).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    put_chat_attachments_handler(state.core.settings.clone(), user, payload).await
}

async fn route_get_network(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_network_settings_handler(state.core.settings.clone(), user).await
}

async fn route_put_network(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload = match parse_json_body::<NetworkSettingsUpdatePayload>(req).await {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    put_network_settings_handler(state.core.settings.clone(), user, payload).await
}

async fn route_get_tour_status(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_tour_status_handler(state.core.paths.clone(), user).await
}

async fn route_post_tour_reopen(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_UI") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    post_tour_reopen_handler().await.into_response()
}

/// Applies CORS headers to native Rust routes (mirroring `deeptutor/api/main.py::_build_cors_settings`),
/// without touching responses already handled and decorated by the Python fallback proxy.
pub(crate) async fn native_cors_middleware(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let origin = req
        .headers()
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let is_preflight = req.method() == Method::OPTIONS
        && origin.is_some()
        && req
            .headers()
            .contains_key(header::ACCESS_CONTROL_REQUEST_METHOD);

    let allowed = origin
        .as_deref()
        .is_some_and(|o| origin_allowed(o, &state.core));

    if is_preflight {
        let mut resp = StatusCode::OK.into_response();
        if let Some(ref orig) = origin
            && allowed
        {
            apply_cors_headers(resp.headers_mut(), orig, req.headers());
        }
        return resp;
    }

    let req_headers = req.headers().clone();
    let mut resp = next.run(req).await;
    if let Some(ref orig) = origin
        && allowed
        && !resp
            .headers()
            .contains_key(header::ACCESS_CONTROL_ALLOW_ORIGIN)
    {
        apply_cors_headers(resp.headers_mut(), orig, &req_headers);
    }
    resp
}

fn origin_allowed(origin: &str, core: &CoreRoutesState) -> bool {
    let auth = core.settings.load_auth(true);
    if !auth.enabled {
        return origin.starts_with("http://") || origin.starts_with("https://");
    }
    let sys = core.settings.load_system(true);
    let fp = sys.frontend_port;
    let defaults = [
        format!("http://localhost:{fp}"),
        format!("http://127.0.0.1:{fp}"),
        "http://localhost:3000".to_string(),
        "http://127.0.0.1:3000".to_string(),
    ];
    if defaults.iter().any(|o| o == origin) {
        return true;
    }
    if !sys.cors_origin.is_empty() && sys.cors_origin == origin {
        return true;
    }
    sys.cors_origins.iter().any(|o| o == origin)
}

fn apply_cors_headers(
    headers: &mut axum::http::HeaderMap,
    origin: &str,
    req_headers: &axum::http::HeaderMap,
) {
    if let Ok(val) = HeaderValue::from_str(origin) {
        headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, val);
    }
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
        HeaderValue::from_static("true"),
    );
    headers.insert(header::VARY, HeaderValue::from_static("Origin"));
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("GET, POST, PUT, PATCH, DELETE, OPTIONS, HEAD"),
    );
    if let Some(req_hdrs) = req_headers.get(header::ACCESS_CONTROL_REQUEST_HEADERS) {
        headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, req_hdrs.clone());
    } else {
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_static("*"),
        );
    }
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/", get(route_root).fallback(proxy_unported_method))
        .route(
            "/health",
            get(route_health_ready).fallback(proxy_unported_method),
        )
        .route(
            "/health/live",
            get(route_health_live).fallback(proxy_unported_method),
        )
        .route(
            "/health/ready",
            get(route_health_ready).fallback(proxy_unported_method),
        )
        .route(
            "/api/modules",
            get(route_modules).fallback(proxy_unported_method),
        )
        .route(
            "/api/system/memory",
            get(route_system_memory).fallback(proxy_unported_method),
        )
        .route(
            "/api/system/update/job",
            get(route_system_update_job).fallback(proxy_unported_method),
        )
        // Phase 1.4 Native /api/sessions routes (unported methods like DELETE/PATCH fall back cleanly)
        .route(
            "/api/sessions/capabilities",
            get(route_sessions_capabilities).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions",
            get(route_list_sessions).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/search",
            get(route_search_sessions).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/recycle-bin",
            get(route_recycle_bin).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/{session_id}",
            get(route_get_session)
                .patch(route_rename_session)
                .delete(route_delete_session)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/{session_id}/organization",
            get(route_get_session_org)
                .patch(route_patch_session_org)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/{session_id}/reply-language",
            patch(route_update_reply_language).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/{session_id}/messages/{message_id}",
            delete(route_delete_turn_by_message).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/{session_id}/messages/{message_id}/events",
            get(route_get_message_events).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/{session_id}/branch-selection",
            put(route_update_branch_selection).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/{session_id}/restore",
            post(route_restore_session).fallback(proxy_unported_method),
        )
        .route(
            "/api/sessions/{session_id}/purge",
            delete(route_purge_session).fallback(proxy_unported_method),
        )
        // Phase 2.2 Native /api/imports/chat-history routes
        .route(
            "/api/imports/chat-history",
            get(route_get_import_chat_history)
                .post(route_post_import_chat_history)
                .fallback(proxy_unported_method),
        )
        // Phase 1.3b Native /api/settings routes (20 high-frequency pure-config endpoints)
        .route(
            "/api/settings/ui",
            get(route_get_settings_ui)
                .put(route_put_settings_ui)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/display",
            get(route_get_settings_display).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/themes",
            get(route_get_settings_themes).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/theme",
            put(route_put_settings_theme).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/language",
            put(route_put_settings_language).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/voice-autoplay",
            put(route_put_voice_autoplay).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/voice-math-speak",
            put(route_put_voice_math_speak).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/chat-response-timeout",
            put(route_put_chat_timeout).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/sidebar",
            get(route_get_sidebar).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/sidebar/description",
            put(route_put_sidebar_desc).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/sidebar/nav-order",
            put(route_put_sidebar_nav).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/enabled-tools",
            put(route_put_enabled_tools).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/reset",
            post(route_post_settings_reset).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/chat-attachments",
            get(route_get_chat_attachments)
                .put(route_put_chat_attachments)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/network",
            get(route_get_network)
                .put(route_put_network)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/tour/status",
            get(route_get_tour_status).fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/tour/reopen",
            post(route_post_tour_reopen).fallback(proxy_unported_method),
        )
        // Phase 2.1 Hybrid Native Unified WebSocket (/ws)
        .route(
            "/ws",
            get(ws_unified::route_unified_ws).fallback(proxy_unported_method),
        )
        // Phase 2.3 Native Memory v3 routes (10 deterministic routes)
        .route(
            "/api/memory/overview",
            get(route_memory_overview).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/resolve_entry/{entry_id}",
            get(route_memory_resolve_entry).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/backup",
            get(route_memory_backup).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/doc/{layer}/{key}",
            get(route_memory_get_doc)
                .put(route_memory_put_doc)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/doc/{layer}/{key}/entry/{entry_id}",
            delete(route_memory_delete_entry).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/doc/{layer}/{key}/reset",
            post(route_memory_reset_doc).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/trace/{surface}",
            get(route_memory_get_trace)
                .delete(route_memory_clear_trace)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/trace/{surface}/day/{day}",
            delete(route_memory_clear_trace_day).fallback(proxy_unported_method),
        )
        // Phase 2.3 Native Notebook CRUD, record & Markdown export routes (14 routes)
        .route(
            "/api/notebooks/health",
            get(route_notebooks_health).fallback(proxy_unported_method),
        )
        .route(
            "/api/notebooks/statistics",
            get(route_notebooks_stats).fallback(proxy_unported_method),
        )
        .route(
            "/api/notebooks/actions/add-record",
            post(route_notebooks_add_record).fallback(proxy_unported_method),
        )
        .route(
            "/api/notebooks/records/{record_id}/location",
            get(route_notebooks_locate_record).fallback(proxy_unported_method),
        )
        .route(
            "/api/notebooks",
            get(route_notebooks_list)
                .post(route_notebooks_create)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/notebooks/{notebook_id}",
            get(route_notebooks_get)
                .put(route_notebooks_update)
                .delete(route_notebooks_delete)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/notebooks/{notebook_id}/export",
            get(route_notebooks_export).fallback(proxy_unported_method),
        )
        .route(
            "/api/notebooks/{notebook_id}/records/{record_id}",
            put(route_notebooks_update_record)
                .delete(route_notebooks_remove_record)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/notebooks/{notebook_id}/records/{record_id}/actions/copy",
            post(route_notebooks_copy_record).fallback(proxy_unported_method),
        )
        .route(
            "/api/notebooks/{notebook_id}/records/{record_id}/actions/move",
            post(route_notebooks_move_record).fallback(proxy_unported_method),
        )
        // Phase 3.1 Native Auth lifecycle (5 routes), Learning Journal (1 route), & M-12 Edge TTS
        .route(
            "/api/auth/status",
            get(route_auth_status).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/is_first_user",
            get(route_auth_is_first_user).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/login",
            post(route_auth_login).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/register",
            post(route_auth_register).fallback(proxy_unported_method),
        )
        .route(
            "/api/auth/logout",
            post(route_auth_logout).fallback(proxy_unported_method),
        )
        .route(
            "/api/learning-journal",
            get(route_get_learning_journal).fallback(proxy_unported_method),
        )
        .route(
            "/api/voice/tts",
            post(route_voice_tts).fallback(proxy_unported_method),
        )
        // Phase 3.2/3.3 Native Settings Catalog (GET + PUT) & Web-Fetch (4 routes)
        .route(
            "/api/settings/catalog",
            get(route_get_settings_catalog)
                .put(route_put_settings_catalog)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/web-fetch",
            get(route_get_web_fetch)
                .put(route_put_web_fetch)
                .fallback(proxy_unported_method),
        )
        // Phase 3.2 Native Question Notebook (15 routes)
        .route(
            "/api/question-notebook/stats",
            get(route_qbank_stats).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/materials",
            get(route_qbank_materials).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/categories",
            get(route_qbank_list_categories)
                .post(route_qbank_create_category)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/categories/{category_id}",
            patch(route_qbank_rename_category)
                .delete(route_qbank_delete_category)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/entries",
            get(route_qbank_list_entries).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/entries/upsert",
            post(route_qbank_upsert_entry).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/entries/lookup/by-question",
            get(route_qbank_lookup_entry).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/entries/categories/bulk",
            post(route_qbank_bulk_categories).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/entries/{entry_id}",
            get(route_qbank_get_entry)
                .patch(route_qbank_update_entry)
                .delete(route_qbank_delete_entry)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/entries/{entry_id}/categories",
            post(route_qbank_add_entry_category).fallback(proxy_unported_method),
        )
        .route(
            "/api/question-notebook/entries/{entry_id}/categories/{category_id}",
            delete(route_qbank_remove_entry_category).fallback(proxy_unported_method),
        )
        // Phase 3.3 Native MarginNote 4 Bridge (M-08, 6 routes)
        .route(
            "/api/marginnote4/pair",
            post(route_mn4_pair).fallback(proxy_unported_method),
        )
        .route(
            "/api/marginnote4/devices",
            get(route_mn4_list_devices).fallback(proxy_unported_method),
        )
        .route(
            "/api/marginnote4/devices/{device_id}",
            delete(route_mn4_revoke_device).fallback(proxy_unported_method),
        )
        .route(
            "/api/marginnote4/status",
            get(route_mn4_status).fallback(proxy_unported_method),
        )
        .route(
            "/api/marginnote4/sync",
            post(route_mn4_sync).fallback(proxy_unported_method),
        )
        .route(
            "/api/marginnote4/heartbeat",
            post(route_mn4_heartbeat).fallback(proxy_unported_method),
        )
        // Phase 3.3 – 3.5 Native Knowledge Base Config, CRUD, Upload & Multi-Engine Search (16 routes)
        // Allow up to 256 MiB multipart uploads (matching `max_file_size_mb: 200` for textbook PDFs).
        .route(
            "/api/knowledge-bases",
            get(route_kb_list)
                .post(route_kb_create)
                .fallback(proxy_unported_method)
                .layer(axum::extract::DefaultBodyLimit::max(256 * 1024 * 1024)),
        )
        .route(
            "/api/knowledge-bases/health",
            get(route_kb_health).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/configs",
            get(route_kb_all_configs).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/default",
            get(route_kb_get_default).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/default/{kb_name}",
            put(route_kb_set_default).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/delete",
            post(route_kb_delete_body).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}",
            get(route_kb_detail)
                .delete(route_kb_delete)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/config",
            get(route_kb_get_config)
                .put(route_kb_put_config)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/files",
            get(route_kb_list_files).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/files/{*filename}",
            get(crate::phase5d_routes::route_kb_download_file)
                .post(crate::phase5d_routes::route_kb_files_post_dispatch)
                .delete(route_kb_delete_file)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/folders",
            post(route_kb_create_folder).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/upload",
            post(route_kb_upload_files)
                .fallback(proxy_unported_method)
                .layer(axum::extract::DefaultBodyLimit::max(256 * 1024 * 1024)),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/search",
            post(route_kb_search).fallback(proxy_unported_method),
        )
        // Phase 3.4 – 3.5 Native Subagents Registry, Settings & Connections CRUD (M-14, 6 routes)
        .route(
            "/api/subagents/detect",
            get(route_subagents_detect).fallback(proxy_unported_method),
        )
        .route(
            "/api/subagents/settings",
            get(route_subagents_get_settings)
                .put(route_subagents_put_settings)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/subagents/connections",
            get(route_subagents_connections)
                .post(route_subagents_create_connection)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/subagents/connections/{name}",
            delete(route_subagents_delete_connection).fallback(proxy_unported_method),
        )
        // Phase 3.5 Native Partners Config, Souls & M-11 Channel Schema (13 routes)
        .route(
            "/api/partners/channels/schema",
            get(route_partners_channel_schema).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/souls",
            get(route_partners_list_souls)
                .post(route_partners_create_soul)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/souls/{soul_id}",
            get(route_partners_get_soul)
                .put(route_partners_update_soul)
                .delete(route_partners_delete_soul)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partners",
            get(route_partners_list)
                .post(route_partners_create)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}",
            get(route_partners_get)
                .patch(route_partners_patch)
                .delete(route_partners_delete)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/soul",
            get(route_partners_get_soul_md)
                .put(route_partners_put_soul_md)
                .fallback(proxy_unported_method),
        )
        // Phase 3.5 Native Co-Writer Document Store & Pure-Rust DOCX Import/Export (7 routes)
        .route(
            "/api/documents",
            get(route_cowriter_list)
                .post(route_cowriter_create)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/export/docx",
            post(route_cowriter_export_docx).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/import/docx",
            post(route_cowriter_import_docx).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/{doc_id}",
            get(route_cowriter_get)
                .put(route_cowriter_update)
                .delete(route_cowriter_delete)
                .fallback(proxy_unported_method),
        )
        // Phase 3.6 Native Mastery Path, Immersive Reading & Visualizer Catalog (14 routes)
        .route(
            "/api/mastery-paths/topics/index",
            get(route_mastery_topics_index).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/topics",
            get(route_mastery_topics_list)
                .post(crate::phase5b_routes::route_mastery_create_topic)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/progress",
            get(route_mastery_progress_list).fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/progress/{book_id}",
            get(route_mastery_progress_get)
                .patch(crate::phase5b_routes::route_mastery_progress_patch)
                .delete(crate::phase5b_routes::route_mastery_progress_delete)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/mastery-paths/reading/records",
            get(route_mastery_reading_records).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/supported-formats",
            get(route_reading_supported_formats).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/index",
            get(route_reading_workspaces_index).fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces",
            get(route_reading_list_workspaces)
                .post(route_reading_create_workspace)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/workspaces/{workspace_id}",
            get(route_reading_get_workspace)
                .patch(route_reading_patch_workspace)
                .delete(route_reading_delete_workspace)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/reading/materials",
            get(route_reading_list_materials)
                .post(crate::phase5c_routes::route_reading_upload_material)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/visualizers/list",
            get(route_visualizers_list).fallback(proxy_unported_method),
        )
        // Phase 4A Native Workbench, First-Paint, Personas, Skills, MCP (23 routes)
        .route(
            "/api/capabilities/registered",
            get(route_capabilities_registered).fallback(proxy_unported_method),
        )
        .route(
            "/api/tools",
            get(route_builtin_tools).fallback(proxy_unported_method),
        )
        .route(
            "/api/plugins/catalog",
            get(route_plugins_catalog).fallback(proxy_unported_method),
        )
        .route(
            "/api/plugins/state",
            get(route_plugins_state).fallback(proxy_unported_method),
        )
        .route(
            "/api/plugins/extensions",
            get(route_plugins_extensions).fallback(proxy_unported_method),
        )
        .route(
            "/api/personas",
            get(route_personas_list)
                .post(route_personas_create)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/personas/{name}",
            get(route_personas_get)
                .put(route_personas_update)
                .delete(route_personas_delete)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/skills/tags/list",
            get(route_skills_list_tags).fallback(proxy_unported_method),
        )
        .route(
            "/api/skills/tags/create",
            post(route_skills_create_tag).fallback(proxy_unported_method),
        )
        .route(
            "/api/skills/tags/{tag}",
            put(route_skills_rename_tag)
                .delete(route_skills_delete_tag)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/skills/list",
            get(route_skills_list).fallback(proxy_unported_method),
        )
        .route(
            "/api/skills/create",
            post(route_skills_create).fallback(proxy_unported_method),
        )
        .route(
            "/api/skills/{name}",
            get(route_skills_get)
                .put(route_skills_update)
                .delete(route_skills_delete)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/mcp",
            get(route_mcp_get)
                .put(route_mcp_put)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/mcp/servers/{name}",
            put(route_mcp_upsert_server)
                .delete(route_mcp_delete_server)
                .fallback(proxy_unported_method),
        )
        // Phase 4A Native Dashboard (5 routes)
        .route(
            "/api/dashboard/recent",
            get(route_dashboard_recent).fallback(proxy_unported_method),
        )
        .route(
            "/api/dashboard/suggestions",
            get(route_dashboard_suggestions).fallback(proxy_unported_method),
        )
        .route(
            "/api/dashboard/suggestions/refresh",
            post(route_dashboard_suggestions_refresh).fallback(proxy_unported_method),
        )
        .route(
            "/api/dashboard/learning-index",
            get(route_dashboard_learning_index).fallback(proxy_unported_method),
        )
        .route(
            "/api/dashboard/source-library/{kind}",
            get(route_dashboard_source_library).fallback(proxy_unported_method),
        )
        // Phase 4A Native Task Board (`tasks.sqlite`, 7 routes)
        .route(
            "/api/task-board",
            get(route_task_board_get).fallback(proxy_unported_method),
        )
        .route(
            "/api/task-board/events",
            get(route_task_board_events).fallback(proxy_unported_method),
        )
        .route(
            "/api/task-board/cards",
            post(route_task_board_create_card).fallback(proxy_unported_method),
        )
        .route(
            "/api/task-board/cards/{card_id}",
            patch(route_task_board_patch_card).fallback(proxy_unported_method),
        )
        .route(
            "/api/task-board/colors",
            put(route_task_board_put_colors).fallback(proxy_unported_method),
        )
        .route(
            "/api/task-board/sessions/{session_id}",
            put(route_task_board_link_tasks).fallback(proxy_unported_method),
        )
        .route(
            "/api/task-board/sessions/{session_id}/status",
            patch(route_task_board_link_status).fallback(proxy_unported_method),
        )
        // Phase 4A Native Calendar (`calendar.sqlite` + RFC 5545 ICS, 14 routes)
        .route(
            "/api/calendar/calendars",
            get(route_calendar_list_calendars)
                .post(route_calendar_create_calendar)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/calendar/calendars/{id}",
            patch(route_calendar_patch_calendar)
                .delete(route_calendar_delete_calendar)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/calendar/events",
            get(route_calendar_list_events)
                .post(route_calendar_create_event)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/calendar/events/{id}",
            patch(route_calendar_patch_event)
                .delete(route_calendar_delete_event)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/calendar/undo/{token}",
            post(route_calendar_undo).fallback(proxy_unported_method),
        )
        .route(
            "/api/calendar/search",
            get(route_calendar_search).fallback(proxy_unported_method),
        )
        .route(
            "/api/calendar/layers",
            get(route_calendar_layers).fallback(proxy_unported_method),
        )
        .route(
            "/api/calendar/export.ics",
            get(route_calendar_export_ics).fallback(proxy_unported_method),
        )
        .route(
            "/api/calendar/stream",
            get(route_calendar_stream).fallback(proxy_unported_method),
        )
        .route(
            "/api/calendar/task-blocks",
            get(route_calendar_task_blocks).fallback(proxy_unported_method),
        )
        // Phase 4A/5A Native Workspace Registrations (GET + POST)
        .route(
            "/api/settings/workspace/registrations",
            get(route_workspace_registrations)
                .post(crate::phase5a_routes::route_workspace_create_registration)
                .fallback(proxy_unported_method),
        )
        .merge(crate::phase5a_routes::router())
        .merge(crate::phase5b_routes::router())
        .merge(crate::phase5c_routes::router())
        .merge(crate::phase5d_routes::router())
        .merge(crate::phase5e_routes::router())
        .merge(crate::phase6a_routes::router())
}

// ── Phase 2.3 Native /api/memory handlers ───────────────────────────

fn has_custom_workspace(req: &Request) -> bool {
    let has_ws_header = req
        .headers()
        .get("x-deeptutor-workspace")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| !v.trim().is_empty());
    let has_ws_query = req.uri().query().is_some_and(|q| {
        q.split('&').any(|pair| {
            pair.strip_prefix("dt_workspace=")
                .is_some_and(|v| !v.trim().is_empty())
        })
    });
    has_ws_header || has_ws_query
}

fn should_fallback_memory(state: &AppState, req: &Request) -> bool {
    unit_killed_to_original("MEMORY")
        || state.core.auth.pocketbase_enabled()
        || has_custom_workspace(req)
}

async fn route_memory_overview(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_memory(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_memory_overview_handler(state.core.paths.clone(), user).await
}

async fn route_memory_resolve_entry(
    State(state): State<AppState>,
    Path(entry_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_memory(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    resolve_memory_entry_handler(state.core.paths.clone(), user, entry_id).await
}

async fn route_memory_backup(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_memory(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    list_memory_backups_handler(state.core.paths.clone(), user).await
}

async fn route_memory_get_doc(
    State(state): State<AppState>,
    Path((layer, key)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_memory(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_memory_doc_handler(state.core.paths.clone(), user, layer, key).await
}

async fn route_memory_put_doc(
    State(state): State<AppState>,
    Path((layer, key)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_memory(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: MemoryDocWritePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    put_memory_doc_handler(state.core.paths.clone(), user, layer, key, payload).await
}

async fn route_memory_delete_entry(
    State(state): State<AppState>,
    Path((layer, key, entry_id)): Path<(String, String, String)>,
    req: Request,
) -> Response {
    if should_fallback_memory(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    delete_memory_entry_handler(state.core.paths.clone(), user, layer, key, entry_id).await
}

async fn route_memory_reset_doc(
    State(state): State<AppState>,
    Path((layer, key)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_memory(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reset_memory_doc_handler(state.core.paths.clone(), user, layer, key).await
}

async fn route_memory_get_trace(
    State(state): State<AppState>,
    Path(surface): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_memory(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<MemoryTraceQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or(MemoryTraceQuery {
            limit: 200,
            offset: 0,
        });
    get_memory_trace_handler(state.core.paths.clone(), user, surface, query).await
}

async fn route_memory_clear_trace(
    State(state): State<AppState>,
    Path(surface): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_memory(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    clear_memory_trace_handler(state.core.paths.clone(), user, surface).await
}

async fn route_memory_clear_trace_day(
    State(state): State<AppState>,
    Path((surface, day)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_memory(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    clear_memory_trace_day_handler(state.core.paths.clone(), user, surface, day).await
}

// ── Phase 2.3 Native /api/notebooks handlers ────────────────────────

fn should_fallback_notebooks(state: &AppState, req: &Request) -> bool {
    unit_killed_to_original("NOTEBOOKS")
        || state.core.auth.pocketbase_enabled()
        || has_custom_workspace(req)
}

async fn route_notebooks_health(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    notebook_health_handler().await.into_response()
}

async fn route_notebooks_list(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    list_notebooks_handler(state.core.paths.clone(), user).await
}

async fn route_notebooks_stats(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    notebook_statistics_handler(state.core.paths.clone(), user).await
}

async fn route_notebooks_create(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateNotebookPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    create_notebook_handler(state.core.paths.clone(), user, payload).await
}

async fn route_notebooks_get(
    State(state): State<AppState>,
    Path(notebook_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_notebook_handler(state.core.paths.clone(), user, notebook_id).await
}

async fn route_notebooks_update(
    State(state): State<AppState>,
    Path(notebook_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: UpdateNotebookPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    update_notebook_handler(state.core.paths.clone(), user, notebook_id, payload).await
}

async fn route_notebooks_delete(
    State(state): State<AppState>,
    Path(notebook_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    delete_notebook_handler(state.core.paths.clone(), user, notebook_id).await
}

async fn route_notebooks_add_record(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 16 * 1024 * 1024).await else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "Invalid request body" })),
        )
            .into_response();
    };
    let payload: AddRecordPayload = match serde_json::from_slice(&bytes) {
        Ok(p) => p,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "detail": format!("{err}") })),
            )
                .into_response();
        }
    };
    // When summary is blank, Python's NotebookSummarizeAgent synthesizes one via LLM.
    if payload.summary.trim().is_empty() {
        let rebuilt = Request::from_parts(parts, axum::body::Body::from(bytes));
        return original::proxy(State(state.original), rebuilt).await;
    }
    let user = match state.core.auth.authenticate_headers(&parts.headers) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    add_record_handler(state.core.paths.clone(), user, payload).await
}

async fn route_notebooks_remove_record(
    State(state): State<AppState>,
    Path((notebook_id, record_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    remove_record_handler(state.core.paths.clone(), user, notebook_id, record_id).await
}

async fn route_notebooks_locate_record(
    State(state): State<AppState>,
    Path(record_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<LocateRecordQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or(LocateRecordQuery {
            notebook_id: String::new(),
        });
    locate_record_handler(state.core.paths.clone(), user, record_id, query).await
}

async fn route_notebooks_update_record(
    State(state): State<AppState>,
    Path((notebook_id, record_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let changes: serde_json::Map<String, serde_json::Value> = match parse_json_body(req).await {
        Ok(m) => m,
        Err(resp) => return resp,
    };
    update_record_handler(
        state.core.paths.clone(),
        user,
        notebook_id,
        record_id,
        changes,
    )
    .await
}

async fn route_notebooks_copy_record(
    State(state): State<AppState>,
    Path((notebook_id, record_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: MoveRecordPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    copy_record_handler(
        state.core.paths.clone(),
        user,
        notebook_id,
        record_id,
        payload,
    )
    .await
}

async fn route_notebooks_move_record(
    State(state): State<AppState>,
    Path((notebook_id, record_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: MoveRecordPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    move_record_handler(
        state.core.paths.clone(),
        user,
        notebook_id,
        record_id,
        payload,
    )
    .await
}

async fn route_notebooks_export(
    State(state): State<AppState>,
    Path(notebook_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_notebooks(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    export_notebook_handler(state.core.paths.clone(), user, notebook_id).await
}

// ── Phase 3.1 Native /api/auth, /api/learning-journal, & M-12 /api/voice/tts ─

fn should_fallback_auth(state: &AppState) -> bool {
    if unit_killed_to_original("AUTH") || state.core.auth.pocketbase_enabled() {
        return true;
    }
    !state
        .core
        .auth
        .auth_settings()
        .private_login_hosts
        .is_empty()
}

async fn route_auth_status(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    auth_status_handler(state.core.auth.clone(), req.headers().clone()).await
}

async fn route_auth_is_first_user(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    is_first_user_handler(state.core.auth.clone()).await
}

async fn route_auth_login(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let payload: LoginPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    login_handler(state.core.auth.clone(), payload).await
}

async fn route_auth_register(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let payload: RegisterPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    register_handler(state.core.auth.clone(), payload).await
}

async fn route_auth_logout(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_auth(&state) {
        return original::proxy(State(state.original), req).await;
    }
    logout_handler(state.core.auth.clone()).await
}

async fn route_get_learning_journal(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("LEARNING_JOURNAL")
        || state.core.auth.pocketbase_enabled()
        || has_custom_workspace(&req)
    {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_learning_journal_handler(state.core.paths.clone(), user).await
}

#[derive(Debug, Deserialize)]
struct VoiceTtsPayload {
    text: String,
    #[serde(default)]
    voice: Option<String>,
    #[serde(default)]
    format: Option<String>,
}

struct ActiveEdgeTtsConfig {
    default_voice: String,
    speed: Option<f64>,
    default_format: String,
}

fn resolve_active_edge_tts_config(
    paths: &deeptutor_config::RuntimePaths,
) -> Option<ActiveEdgeTtsConfig> {
    let catalog_path = paths.settings_dir().join("model_catalog.json");
    if !catalog_path.is_file() {
        return None;
    }
    let raw = std::fs::read_to_string(&catalog_path).ok()?;
    let root: Value = serde_json::from_str(&raw).ok()?;
    let tts = root.get("services")?.get("tts")?;
    let active_profile_id = tts.get("active_profile_id").and_then(Value::as_str)?;
    let profiles = tts.get("profiles")?.as_array()?;
    let profile = profiles
        .iter()
        .find(|p| p.get("id").and_then(Value::as_str) == Some(active_profile_id))?;

    let connection = profile
        .get("connection_id")
        .and_then(Value::as_str)
        .and_then(|cid| {
            root.get("connections")
                .and_then(Value::as_array)
                .and_then(|arr| {
                    arr.iter()
                        .find(|c| c.get("id").and_then(Value::as_str) == Some(cid))
                })
        });

    let binding = profile
        .get("binding")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            connection
                .and_then(|c| c.get("binding"))
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
        })?
        .trim()
        .to_ascii_lowercase();

    if !matches!(binding.as_str(), "edge" | "edge_tts" | "edge-tts") {
        return None;
    }

    let active_model_id = tts
        .get("active_model_id")
        .and_then(Value::as_str)
        .or_else(|| profile.get("active_model_id").and_then(Value::as_str));
    let models = profile.get("models").and_then(Value::as_array)?;
    let model = active_model_id
        .and_then(|mid| {
            models.iter().find(|m| {
                m.get("id").and_then(Value::as_str) == Some(mid)
                    || m.get("model").and_then(Value::as_str) == Some(mid)
            })
        })
        .or_else(|| models.first())?;
    let model_name = model
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .unwrap_or("");
    if model_name.is_empty() {
        return None;
    }

    let default_voice = model
        .get("voice")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(EDGE_DEFAULT_VOICE)
        .to_string();
    let speed = model.get("speed").and_then(|v| {
        v.as_f64()
            .or_else(|| v.as_str().and_then(|s| s.trim().parse::<f64>().ok()))
    });
    let default_format = model
        .get("response_format")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("mp3")
        .to_ascii_lowercase();

    Some(ActiveEdgeTtsConfig {
        default_voice,
        speed,
        default_format,
    })
}

async fn route_voice_tts(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("VOICE_EDGE") {
        return original::proxy(State(state.original), req).await;
    }
    let Some(edge_cfg) = resolve_active_edge_tts_config(&state.core.paths) else {
        return original::proxy(State(state.original), req).await;
    };

    let (parts, body) = req.into_parts();
    if let Err(rej) = state.core.auth.authenticate_headers(&parts.headers) {
        return rej.into_response();
    }
    let Ok(bytes) = axum::body::to_bytes(body, 2 * 1024 * 1024).await else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "Invalid request body" })),
        )
            .into_response();
    };
    let payload: VoiceTtsPayload = match serde_json::from_slice(&bytes) {
        Ok(p) => p,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "detail": format!("{err}") })),
            )
                .into_response();
        }
    };
    let effective_format = payload
        .format
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_ascii_lowercase)
        .unwrap_or_else(|| edge_cfg.default_format.clone());
    if effective_format != "mp3" {
        let rebuilt = Request::from_parts(parts, axum::body::Body::from(bytes));
        return original::proxy(State(state.original), rebuilt).await;
    }

    let voice = payload
        .voice
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&edge_cfg.default_voice);

    match synthesize_edge_mp3(&payload.text, Some(voice), edge_cfg.speed).await {
        Ok((audio, mime)) => {
            let mut resp = (StatusCode::OK, audio).into_response();
            resp.headers_mut()
                .insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
            resp.headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            resp
        }
        Err(MediaError::InvalidInput(msg)) => {
            (StatusCode::BAD_REQUEST, Json(json!({ "detail": msg }))).into_response()
        }
        Err(err) => (
            StatusCode::BAD_GATEWAY,
            Json(json!({ "detail": err.to_string() })),
        )
            .into_response(),
    }
}

// ── Phase 3.2 Native /api/settings/catalog, /web-fetch & /api/question-notebook ─

async fn route_get_settings_catalog(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    match get_catalog_handler(state.core.paths.clone(), user).await {
        Some(resp) => resp,
        None if state.original.mode_label() == "standalone_rust" => {
            let catalog = deeptutor_core_routes::settings_advanced_routes::normalize_model_catalog(
                serde_json::json!({}),
            );
            axum::Json(serde_json::json!({ "catalog": catalog })).into_response()
        }
        // Catalog file does not exist yet: let Python bootstrap defaults/legacy migration.
        None => original::proxy(State(state.original), req).await,
    }
}

async fn route_get_web_fetch(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_web_fetch_settings_handler(state.core.settings.clone(), user).await
}

async fn route_put_web_fetch(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: WebFetchSettingsUpdatePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    put_web_fetch_settings_handler(state.core.settings.clone(), user, payload).await
}

fn should_fallback_qbank(state: &AppState, req: &Request) -> bool {
    unit_killed_to_original("QUESTION_NOTEBOOK")
        || state.core.auth.pocketbase_enabled()
        || has_custom_workspace(req)
}

async fn route_qbank_stats(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    stats_handler(state.core.paths.clone(), user).await
}

async fn route_qbank_materials(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    materials_handler(state.core.paths.clone(), user).await
}

async fn route_qbank_list_categories(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    list_categories_handler(state.core.paths.clone(), user).await
}

async fn route_qbank_create_category(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CategoryNamePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    create_category_handler(state.core.paths.clone(), user, payload).await
}

async fn route_qbank_rename_category(
    State(state): State<AppState>,
    Path(category_id): Path<i64>,
    req: Request,
) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CategoryNamePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    rename_category_handler(state.core.paths.clone(), user, category_id, payload).await
}

async fn route_qbank_delete_category(
    State(state): State<AppState>,
    Path(category_id): Path<i64>,
    req: Request,
) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    delete_category_handler(state.core.paths.clone(), user, category_id).await
}

async fn route_qbank_list_entries(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = match Query::<ListEntriesQuery>::try_from_uri(req.uri()) {
        Ok(Query(q)) => q,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "detail": format!("{err}") })),
            )
                .into_response();
        }
    };
    list_entries_handler(state.core.paths.clone(), user, query).await
}

async fn route_qbank_lookup_entry(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = match Query::<LookupEntryQuery>::try_from_uri(req.uri()) {
        Ok(Query(q)) => q,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "detail": format!("{err}") })),
            )
                .into_response();
        }
    };
    lookup_entry_handler(state.core.paths.clone(), user, query).await
}

async fn route_qbank_upsert_entry(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 16 * 1024 * 1024).await else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "Invalid request body" })),
        )
            .into_response();
    };
    let payload: UpsertEntryPayload = match serde_json::from_slice(&bytes) {
        Ok(p) => p,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "detail": format!("{err}") })),
            )
                .into_response();
        }
    };
    // Base64 answer images require Python's AttachmentStore persistence.
    if payload.has_base64_images() {
        let rebuilt = Request::from_parts(parts, axum::body::Body::from(bytes));
        return original::proxy(State(state.original), rebuilt).await;
    }
    let user = match state.core.auth.authenticate_headers(&parts.headers) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    upsert_entry_handler(state.core.paths.clone(), user, payload).await
}

async fn route_qbank_get_entry(
    State(state): State<AppState>,
    Path(entry_id): Path<i64>,
    req: Request,
) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_entry_handler(state.core.paths.clone(), user, entry_id).await
}

async fn route_qbank_update_entry(
    State(state): State<AppState>,
    Path(entry_id): Path<i64>,
    req: Request,
) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: UpdateEntryPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    update_entry_handler(state.core.paths.clone(), user, entry_id, payload).await
}

async fn route_qbank_delete_entry(
    State(state): State<AppState>,
    Path(entry_id): Path<i64>,
    req: Request,
) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let paths_probe = state.core.paths.clone();
    let user_probe = user.clone();
    let has_images = tokio::task::spawn_blocking(move || {
        entry_has_answer_images(&paths_probe, &user_probe, entry_id)
    })
    .await;
    if matches!(has_images, Ok(Ok(Some(true)))) {
        // Delegate image cleanup to Python's AttachmentStore.
        return original::proxy(State(state.original), req).await;
    }
    delete_entry_handler(state.core.paths.clone(), user, entry_id).await
}

async fn route_qbank_bulk_categories(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: BulkCategoryPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    bulk_link_entries_handler(state.core.paths.clone(), user, payload).await
}

async fn route_qbank_add_entry_category(
    State(state): State<AppState>,
    Path(entry_id): Path<i64>,
    req: Request,
) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CategoryAddPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    add_entry_to_category_handler(state.core.paths.clone(), user, entry_id, payload).await
}

async fn route_qbank_remove_entry_category(
    State(state): State<AppState>,
    Path((entry_id, category_id)): Path<(i64, i64)>,
    req: Request,
) -> Response {
    if should_fallback_qbank(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    remove_entry_from_category_handler(state.core.paths.clone(), user, entry_id, category_id).await
}

// ── Phase 3.3 Native PUT /api/settings/catalog, /api/marginnote4/*, & /api/knowledge-bases/* ─

async fn route_put_settings_catalog(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SETTINGS_CATALOG") {
        return original::proxy(State(state.original), req).await;
    }
    let (parts, body) = req.into_parts();
    let Ok(bytes) = axum::body::to_bytes(body, 4 * 1024 * 1024).await else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "Invalid request body" })),
        )
            .into_response();
    };
    let payload: CatalogUpdatePayload = match serde_json::from_slice(&bytes) {
        Ok(p) => p,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "detail": format!("{err}") })),
            )
                .into_response();
        }
    };
    if payload.touches_codex_binding() {
        let rebuilt = Request::from_parts(parts, axum::body::Body::from(bytes));
        return original::proxy(State(state.original), rebuilt).await;
    }
    let user = match state.core.auth.authenticate_headers(&parts.headers) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    put_catalog_handler(state.core.paths.clone(), user, payload).await
}

fn should_fallback_mn4(state: &AppState, req: &Request) -> bool {
    unit_killed_to_original("MARGINNOTE4")
        || state.core.auth.pocketbase_enabled()
        || has_custom_workspace(req)
}

async fn route_mn4_pair(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mn4(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let headers = req.headers().clone();
    let user = match state.core.auth.authenticate_headers(&headers) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: PairDevicePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    pair_device_handler(state.core.paths.clone(), user, headers, payload).await
}

async fn route_mn4_list_devices(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mn4(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let headers = req.headers().clone();
    let user = match state.core.auth.authenticate_headers(&headers) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    list_devices_handler(state.core.paths.clone(), user, headers).await
}

async fn route_mn4_revoke_device(
    State(state): State<AppState>,
    Path(device_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mn4(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let headers = req.headers().clone();
    let user = match state.core.auth.authenticate_headers(&headers) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    revoke_device_handler(state.core.paths.clone(), user, headers, device_id).await
}

async fn route_mn4_status(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mn4(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let headers = req.headers().clone();
    let user = match state.core.auth.authenticate_headers(&headers) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mn4_status_handler(state.core.paths.clone(), user, headers).await
}

async fn route_mn4_sync(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mn4(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let headers = req.headers().clone();
    let Ok(bytes) = axum::body::to_bytes(req.into_body(), 32 * 1024 * 1024).await else {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "Invalid request body" })),
        )
            .into_response();
    };
    let payload: SyncObjectsPayload = match serde_json::from_slice(&bytes) {
        Ok(p) => p,
        Err(err) => {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({ "detail": format!("{err}") })),
            )
                .into_response();
        }
    };
    sync_objects_handler(state.core.paths.clone(), headers, payload).await
}

async fn route_mn4_heartbeat(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mn4(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    heartbeat_handler(state.core.paths.clone(), req.headers().clone()).await
}

fn should_fallback_kb(state: &AppState, req: &Request) -> bool {
    unit_killed_to_original("KB")
        || state.core.auth.pocketbase_enabled()
        || has_custom_workspace(req)
}

async fn route_kb_health(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    kb_health_handler(state.core.paths.clone(), user).await
}

async fn route_kb_all_configs(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_all_kb_configs_handler(state.core.paths.clone(), user).await
}

async fn route_kb_get_config(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_kb_config_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_put_config(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let updates: serde_json::Map<String, Value> = match parse_json_body(req).await {
        Ok(m) => m,
        Err(resp) => return resp,
    };
    put_kb_config_handler(state.core.paths.clone(), user, kb_name, updates).await
}

async fn route_kb_get_default(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_default_kb_handler(state.core.paths.clone(), user).await
}

async fn route_kb_set_default(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    set_default_kb_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_search(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: KbSearchPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    search_kb_handler(state.core.paths.clone(), user, kb_name, payload).await
}

// ── Phase 3.4 Native /api/subagents/* handlers (M-14) ───────────────

async fn route_subagents_detect(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SUBAGENTS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    detect_subagents_handler().await
}

async fn route_subagents_get_settings(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SUBAGENTS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    get_subagent_settings_handler(state.core.paths.clone()).await
}

async fn route_subagents_put_settings(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SUBAGENTS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: SubagentSettingsUpdatePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    put_subagent_settings_handler(state.core.paths.clone(), user, payload).await
}

async fn route_subagents_connections(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SUBAGENTS") || has_custom_workspace(&req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    list_subagent_connections_handler(state.core.paths.clone(), user).await
}

async fn route_subagents_create_connection(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SUBAGENTS") || has_custom_workspace(&req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: ConnectSubagentPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    create_subagent_connection_handler(state.core.paths.clone(), user, payload).await
}

async fn route_subagents_delete_connection(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SUBAGENTS") || has_custom_workspace(&req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    delete_subagent_connection_handler(state.core.paths.clone(), user, name).await
}

// ── Phase 3.5 Native KB CRUD & Files handlers ───────────────────────

const RESERVED_KB_STATIC_SEGMENTS: &[&str] = &[
    "rag-providers",
    "rag-pipelines",
    "embedding-usage",
    "supported-file-types",
    "kiwix-catalog",
    "kiwix-articles",
    "list",
];

async fn route_kb_list(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    list_kbs_handler(state.core.paths.clone(), user).await
}

async fn route_kb_create(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let multipart = match Multipart::from_request(req, &state).await {
        Ok(mp) => mp,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "detail": format!("Expected multipart form: {e}") })),
            )
                .into_response();
        }
    };
    create_kb_multipart_handler(state.core.paths.clone(), user, multipart).await
}

async fn route_kb_detail(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_kb(&state, &req) || RESERVED_KB_STATIC_SEGMENTS.contains(&kb_name.as_str()) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_kb_detail_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_delete(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    delete_kb_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_delete_body(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: DeleteKbBodyPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    delete_kb_handler(state.core.paths.clone(), user, payload.name).await
}

async fn route_kb_list_files(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    list_kb_files_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_create_folder(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateKbFolderPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    create_kb_folder_handler(state.core.paths.clone(), user, kb_name, payload).await
}

async fn route_kb_upload_files(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let multipart = match Multipart::from_request(req, &state).await {
        Ok(mp) => mp,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "detail": format!("Expected multipart form: {e}") })),
            )
                .into_response();
        }
    };
    upload_kb_files_handler(state.core.paths.clone(), user, kb_name, multipart).await
}

async fn route_kb_delete_file(
    State(state): State<AppState>,
    Path((kb_name, filename)): Path<(String, String)>,
    req: Request,
) -> Response {
    if should_fallback_kb(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    delete_kb_file_handler(state.core.paths.clone(), user, kb_name, filename).await
}

// ── Phase 3.5 Native /api/partners/* handlers (M-11) ────────────────

const RESERVED_PARTNER_STATIC_SEGMENTS: &[&str] = &[
    "navigation",
    "consultation-session",
    "recent",
    "soul-sources",
    "tool-options",
    "commands",
    "drafts",
];

#[derive(Debug, Deserialize, Default)]
struct PartnerGetQuery {
    #[serde(default)]
    include_secrets: bool,
}

fn should_fallback_partners(state: &AppState, req: &Request) -> bool {
    unit_killed_to_original("PARTNERS")
        || state.core.auth.pocketbase_enabled()
        || has_custom_workspace(req)
}

async fn route_partners_channel_schema(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_partners(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    partner_channels_schema_handler().await
}

async fn route_partners_list_souls(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_partners(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    list_souls_handler(state.core.paths.clone()).await
}

async fn route_partners_create_soul(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_partners(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: SoulCreatePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    create_soul_handler(state.core.paths.clone(), user, payload).await
}

async fn route_partners_get_soul(
    State(state): State<AppState>,
    Path(soul_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_partners(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    get_soul_handler(state.core.paths.clone(), soul_id).await
}

async fn route_partners_update_soul(
    State(state): State<AppState>,
    Path(soul_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_partners(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: SoulUpdatePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    update_soul_handler(state.core.paths.clone(), user, soul_id, payload).await
}

async fn route_partners_delete_soul(
    State(state): State<AppState>,
    Path(soul_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_partners(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    delete_soul_handler(state.core.paths.clone(), user, soul_id).await
}

async fn route_partners_list(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_partners(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    list_partners_handler(state.core.paths.clone(), user).await
}

async fn route_partners_create(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_partners(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreatePartnerPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    create_partner_handler(state.core.paths.clone(), user, payload).await
}

async fn route_partners_get(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_partners(&state, &req)
        || RESERVED_PARTNER_STATIC_SEGMENTS.contains(&partner_id.as_str())
    {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let include_secrets = Query::<PartnerGetQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q.include_secrets)
        .unwrap_or(false);
    get_partner_handler(state.core.paths.clone(), user, partner_id, include_secrets).await
}

async fn route_partners_patch(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_partners(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let patch: serde_json::Map<String, Value> = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    patch_partner_handler(state.core.paths.clone(), user, partner_id, patch).await
}

async fn route_partners_delete(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_partners(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    delete_partner_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partners_get_soul_md(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_partners(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_partner_soul_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partners_put_soul_md(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_partners(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: PartnerSoulPutPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    put_partner_soul_handler(state.core.paths.clone(), user, partner_id, payload).await
}

// ── Phase 3.5 Native /api/documents/* (Co-Writer) handlers ──────────

fn should_fallback_cowriter(state: &AppState, req: &Request) -> bool {
    unit_killed_to_original("CO_WRITER")
        || state.core.auth.pocketbase_enabled()
        || has_custom_workspace(req)
}

fn is_cowriter_static_segment(seg: &str) -> bool {
    matches!(
        seg,
        "history" | "review" | "flashcards" | "actions" | "tool-calls"
    )
}

async fn route_cowriter_list(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_cowriter(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    list_documents_handler(state.core.paths.clone(), user).await
}

async fn route_cowriter_create(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_cowriter(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateDocumentPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    create_document_handler(state.core.paths.clone(), user, payload).await
}

async fn route_cowriter_get(
    State(state): State<AppState>,
    Path(doc_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_cowriter(&state, &req) || is_cowriter_static_segment(&doc_id) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_document_handler(state.core.paths.clone(), user, doc_id).await
}

async fn route_cowriter_update(
    State(state): State<AppState>,
    Path(doc_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_cowriter(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let patch: serde_json::Map<String, Value> = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    update_document_handler(state.core.paths.clone(), user, doc_id, patch).await
}

async fn route_cowriter_delete(
    State(state): State<AppState>,
    Path(doc_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_cowriter(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    delete_document_handler(state.core.paths.clone(), user, doc_id).await
}

async fn route_cowriter_export_docx(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_cowriter(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    let payload: ExportDocxPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    export_docx_handler(payload).await
}

async fn route_cowriter_import_docx(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_cowriter(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let multipart = match Multipart::from_request(req, &state).await {
        Ok(mp) => mp,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "detail": format!("Expected multipart form: {e}") })),
            )
                .into_response();
        }
    };
    import_docx_handler(state.core.paths.clone(), user, multipart).await
}

// ── Phase 3.6 Native Mastery Path, Reading & Visualizers handlers ────

fn should_fallback_mastery(state: &AppState, req: &Request) -> bool {
    unit_killed_to_original("MASTERY")
        || state.core.auth.pocketbase_enabled()
        || has_custom_workspace(req)
}

async fn route_mastery_topics_index(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mastery(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_topics_index_handler(state.core.paths.clone(), user).await
}

async fn route_mastery_topics_list(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mastery(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_topics_list_handler(state.core.paths.clone(), user).await
}

async fn route_mastery_progress_list(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mastery(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_progress_list_handler(state.core.paths.clone(), user).await
}

async fn route_mastery_progress_get(
    State(state): State<AppState>,
    Path(book_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_mastery(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_progress_get_handler(state.core.paths.clone(), user, book_id).await
}

async fn route_mastery_reading_records(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_mastery(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mastery_reading_records_handler(state.core.paths.clone(), user).await
}

#[derive(Debug, Deserialize, Default)]
struct ReadingSearchQuery {
    #[serde(default)]
    search: String,
}

fn should_fallback_reading(state: &AppState, req: &Request) -> bool {
    unit_killed_to_original("READING")
        || state.core.auth.pocketbase_enabled()
        || has_custom_workspace(req)
}

async fn route_reading_supported_formats(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_reading(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    reading_supported_formats_handler().await
}

async fn route_reading_workspaces_index(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_reading(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_workspaces_index_handler(state.core.paths.clone(), user).await
}

async fn route_reading_list_workspaces(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_reading(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let search = Query::<ReadingSearchQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q.search)
        .unwrap_or_default();
    reading_list_workspaces_handler(state.core.paths.clone(), user, search).await
}

async fn route_reading_create_workspace(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_reading(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateReadingWorkspacePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    if !payload.material_ids.is_empty() {
        // Material binding verification delegates cleanly when initial material_ids are supplied
        return reading_create_workspace_handler(state.core.paths.clone(), user, payload).await;
    }
    reading_create_workspace_handler(state.core.paths.clone(), user, payload).await
}

async fn route_reading_get_workspace(
    State(state): State<AppState>,
    Path(workspace_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_get_workspace_handler(state.core.paths.clone(), user, workspace_id).await
}

async fn route_reading_patch_workspace(
    State(state): State<AppState>,
    Path(workspace_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let patch: serde_json::Map<String, Value> = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    reading_patch_workspace_handler(state.core.paths.clone(), user, workspace_id, patch).await
}

async fn route_reading_delete_workspace(
    State(state): State<AppState>,
    Path(workspace_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_reading(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_delete_workspace_handler(state.core.paths.clone(), user, workspace_id).await
}

async fn route_reading_list_materials(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_reading(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    reading_list_materials_handler(state.core.paths.clone(), user).await
}

async fn route_visualizers_list(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("VISUALIZERS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    list_visualizers_handler().await
}

// ── Phase 4A Native Workbench, Dashboard, Task Board, Calendar & Workspace handlers ──

fn should_fallback_workbench(state: &AppState, req: &Request) -> bool {
    unit_killed_to_original("WORKBENCH")
        || state.core.auth.pocketbase_enabled()
        || has_custom_workspace(req)
}

async fn route_capabilities_registered(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    list_registered_capabilities_handler(state.core.paths.clone()).await
}

async fn route_builtin_tools(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    list_builtin_tools_handler(state.core.paths.clone(), user).await
}

async fn route_plugins_catalog(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    deeptutor_core_routes::plugins_space_routes::plugins_catalog_v2_handler(
        state.core.paths.clone(),
    )
    .await
}

async fn route_plugins_state(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    deeptutor_core_routes::plugins_space_routes::plugins_state_v2_handler(state.core.paths.clone())
        .await
}

async fn route_plugins_extensions(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(rej) = state.core.auth.authenticate_headers(req.headers()) {
        return rej.into_response();
    }
    deeptutor_core_routes::plugins_space_routes::plugins_extensions_v2_handler(
        state.core.paths.clone(),
    )
    .await
}

async fn route_personas_list(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    list_personas_handler(state.core.paths.clone(), user).await
}

async fn route_personas_get(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    get_persona_handler(state.core.paths.clone(), user, name).await
}

async fn route_personas_create(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreatePersonaPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    create_persona_handler(state.core.paths.clone(), user, payload).await
}

async fn route_personas_update(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: UpdatePersonaPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    update_persona_handler(state.core.paths.clone(), user, name, payload).await
}

async fn route_personas_delete(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    delete_persona_handler(state.core.paths.clone(), user, name).await
}

async fn route_skills_list_tags(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    skills_list_tags_handler(state.core.paths.clone(), user).await
}

async fn route_skills_create_tag(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateTagPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    skills_create_tag_handler(state.core.paths.clone(), user, payload).await
}

async fn route_skills_rename_tag(
    State(state): State<AppState>,
    Path(tag): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: RenameTagPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    skills_rename_tag_handler(state.core.paths.clone(), user, tag, payload).await
}

async fn route_skills_delete_tag(
    State(state): State<AppState>,
    Path(tag): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    skills_delete_tag_handler(state.core.paths.clone(), user, tag).await
}

async fn route_skills_list(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    skills_list_handler(state.core.paths.clone(), user).await
}

async fn route_skills_create(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateSkillPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    skills_create_handler(state.core.paths.clone(), user, payload).await
}

fn is_reserved_skill_segment(name: &str) -> bool {
    matches!(name, "hub" | "install" | "tags" | "list" | "create")
}

async fn route_skills_get(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if is_reserved_skill_segment(&name) || should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    skills_get_handler(state.core.paths.clone(), user, name).await
}

async fn route_skills_update(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if is_reserved_skill_segment(&name) || should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: UpdateSkillPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    skills_update_handler(state.core.paths.clone(), user, name, payload).await
}

async fn route_skills_delete(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if is_reserved_skill_segment(&name) || should_fallback_workbench(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    skills_delete_handler(state.core.paths.clone(), user, name).await
}

async fn route_mcp_get(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mcp_get_settings_handler(state.core.paths.clone(), user).await
}

async fn route_mcp_put(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: serde_json::Map<String, Value> = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    mcp_put_settings_handler(state.core.paths.clone(), user, payload).await
}

async fn route_mcp_upsert_server(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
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
    mcp_upsert_server_handler(state.core.paths.clone(), user, name, payload).await
}

async fn route_mcp_delete_server(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    mcp_delete_server_handler(state.core.paths.clone(), user, name).await
}

// ── Phase 4A Dashboard wrappers ─────────────────────────────────────

fn should_fallback_dashboard(state: &AppState, req: &Request) -> bool {
    unit_killed_to_original("DASHBOARD")
        || state.core.auth.pocketbase_enabled()
        || has_custom_workspace(req)
}

async fn route_dashboard_recent(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_dashboard(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<DashboardRecentQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    dashboard_recent_handler(state.core.paths.clone(), user, query).await
}

async fn route_dashboard_suggestions(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_dashboard(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    dashboard_suggestions_handler(state.core.paths.clone(), user).await
}

async fn route_dashboard_suggestions_refresh(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if should_fallback_dashboard(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    dashboard_suggestions_refresh_handler(state.core.paths.clone(), user).await
}

async fn route_dashboard_learning_index(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_dashboard(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let headers = req.headers().clone();
    dashboard_learning_index_handler(state.core.paths.clone(), user, headers).await
}

async fn route_dashboard_source_library(
    State(state): State<AppState>,
    Path(kind): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_dashboard(&state, &req) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let headers = req.headers().clone();
    dashboard_source_library_handler(state.core.paths.clone(), user, kind, headers).await
}

// ── Phase 4A Task Board wrappers ────────────────────────────────────

fn should_fallback_task_board(state: &AppState) -> bool {
    unit_killed_to_original("TASK_BOARD") || state.core.auth.pocketbase_enabled()
}

async fn route_task_board_get(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_task_board(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let headers = req.headers().clone();
    let query = Query::<WorkspaceQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    get_task_board_handler(state.core.paths.clone(), user, headers, query).await
}

async fn route_task_board_events(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_task_board(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let headers = req.headers().clone();
    let query = Query::<WorkspaceQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    task_board_events_sse_handler(state.core.paths.clone(), user, headers, query).await
}

async fn route_task_board_create_card(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_task_board(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let headers = req.headers().clone();
    let query = Query::<WorkspaceQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    let payload: CreateTaskCardPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    create_task_card_handler(state.core.paths.clone(), user, headers, query, payload).await
}

async fn route_task_board_patch_card(
    State(state): State<AppState>,
    Path(card_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_task_board(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let headers = req.headers().clone();
    let query = Query::<WorkspaceQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    let payload: Value = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    patch_task_card_handler(
        state.core.paths.clone(),
        user,
        headers,
        query,
        card_id,
        payload,
    )
    .await
}

async fn route_task_board_put_colors(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_task_board(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let headers = req.headers().clone();
    let query = Query::<WorkspaceQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    let payload: TaskStatusColors = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    put_task_board_colors_handler(state.core.paths.clone(), user, headers, query, payload).await
}

async fn route_task_board_link_tasks(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_task_board(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let headers = req.headers().clone();
    let query = Query::<WorkspaceQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    let payload: LinkTasksPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    put_task_board_session_links_handler(
        state.core.paths.clone(),
        user,
        headers,
        query,
        session_id,
        payload,
    )
    .await
}

async fn route_task_board_link_status(
    State(state): State<AppState>,
    Path(session_id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_task_board(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let headers = req.headers().clone();
    let query = Query::<WorkspaceQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    let payload: LinkStatusPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    patch_task_board_session_status_handler(
        state.core.paths.clone(),
        user,
        headers,
        query,
        session_id,
        payload,
    )
    .await
}

// ── Phase 4A Calendar wrappers ──────────────────────────────────────

fn should_fallback_calendar(state: &AppState) -> bool {
    unit_killed_to_original("CALENDAR") || state.core.auth.pocketbase_enabled()
}

async fn route_calendar_list_calendars(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    calendar_list_calendars_handler(state.core.paths.clone(), user).await
}

async fn route_calendar_create_calendar(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: CreateCalendarPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    calendar_create_calendar_handler(state.core.paths.clone(), user, payload).await
}

async fn route_calendar_patch_calendar(
    State(state): State<AppState>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let payload: UpdateCalendarPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    calendar_patch_calendar_handler(state.core.paths.clone(), user, id, payload).await
}

async fn route_calendar_delete_calendar(
    State(state): State<AppState>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    calendar_delete_calendar_handler(state.core.paths.clone(), user, id).await
}

async fn route_calendar_list_events(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<CalendarRangeQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    calendar_list_events_handler(state.core.paths.clone(), user, query).await
}

async fn route_calendar_create_event(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let headers = req.headers().clone();
    let payload: CreateCalendarEventPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    calendar_create_event_handler(state.core.paths.clone(), user, headers, payload).await
}

async fn route_calendar_patch_event(
    State(state): State<AppState>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_calendar(&state) {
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
    calendar_patch_event_handler(state.core.paths.clone(), user, id, payload).await
}

async fn route_calendar_delete_event(
    State(state): State<AppState>,
    Path(id): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    calendar_delete_event_handler(state.core.paths.clone(), user, id).await
}

async fn route_calendar_undo(
    State(state): State<AppState>,
    Path(token): Path<String>,
    req: Request,
) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    calendar_undo_handler(state.core.paths.clone(), user, token).await
}

async fn route_calendar_search(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<CalendarSearchQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    calendar_search_handler(state.core.paths.clone(), user, query).await
}

async fn route_calendar_layers(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let headers = req.headers().clone();
    let query = Query::<CalendarRangeQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    calendar_layers_handler(state.core.paths.clone(), user, headers, query).await
}

async fn route_calendar_export_ics(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let query = Query::<ExportIcsQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    calendar_export_ics_handler(state.core.paths.clone(), user, query).await
}

async fn route_calendar_stream(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    calendar_stream_sse_handler(state.core.paths.clone(), user).await
}

async fn route_calendar_task_blocks(State(state): State<AppState>, req: Request) -> Response {
    if should_fallback_calendar(&state) {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let headers = req.headers().clone();
    let query = Query::<WorkspaceQuery>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    calendar_task_blocks_handler(state.core.paths.clone(), user, headers, query).await
}

// ── Phase 4A Workspace Registrations wrapper ────────────────────────

async fn route_workspace_registrations(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKSPACE") || state.core.auth.pocketbase_enabled() {
        return original::proxy(State(state.original), req).await;
    }
    let user = match state.core.auth.authenticate_headers(req.headers()) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    workspace_registrations_handler(state.core.paths.clone(), user).await
}
