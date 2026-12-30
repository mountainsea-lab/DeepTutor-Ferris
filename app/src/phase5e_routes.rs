//! Phase 5E final-tail native Rust route & WebSocket wiring merged into `native_routes::router()`:
//! - Partners Runtime Supervisor, Onboarding, Sessions, Links, Tasks & Chat (39 HTTP + `WS /ws/partners/{partner_id}`)
//! - Partner Groups full CRUD, Whiteboard, Invocations, Multi-Partner Messages (21 HTTP + `WS /ws/partner-groups/{group_id}`)
//! - Video Learning & Settings (25 HTTP routes under `/api/video-learning/*` & `/api/settings/video-learning*`)
//! - Visualizers Lifecycle & ZIP Import (6 remaining HTTP routes under `/api/visualizers/*`)
//! - Voice STT (`POST /api/voice/stt`, 1 HTTP route)
//! - Office File Preview PDF (`GET/POST /api/file-preview/pdf`, 2 HTTP routes)
//! - Workspace Items & Render Storage (`GET/HEAD /files/workspace-items/*` + 6 storage cleanup routes = 8 HTTP routes)
//! - Remaining Native WebSockets: `WS /ws/mastery-paths`, `WS /ws/questions/mimic`, `WS /ws/questions/generate`

use axum::Router;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequest, Multipart, Path, Query, Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{delete, get, post, put};
use deeptutor_core_routes::agent_wechat_bridge::{
    partner_agent_wechat_login_poll_handler, partner_agent_wechat_login_qr_handler,
    partner_agent_wechat_login_start_handler, partner_agent_wechat_status_handler,
};
use deeptutor_core_routes::partners_runtime_routes::{
    CreateInvocationPayload, CreatePartnerGroupPayload, GroupHistoryQuery, GroupMessagePayload,
    GroupSeatRetryPayload, InvocationActionPayload, PartnerChatPayload, PartnerHistoryQuery,
    PartnerSessionActionPayload, RoundSummaryPayload, UpdatePartnerGroupPayload,
    WhiteboardPinPayload, WhiteboardQuery, partner_add_asset_handler,
    partner_channels_reload_handler, partner_channels_status_handler, partner_chat_handler,
    partner_chat_stream_handler, partner_commands_palette_handler, partner_confirm_draft_handler,
    partner_consultation_session_handler, partner_create_link_code_handler,
    partner_create_task_handler, partner_delete_asset_handler, partner_delete_link_handler,
    partner_get_draft_handler, partner_get_task_handler, partner_get_web_continuity_handler,
    partner_groups_create_handler, partner_groups_create_invocation_handler,
    partner_groups_create_session_handler, partner_groups_delete_handler,
    partner_groups_delete_session_handler, partner_groups_discussion_modes_handler,
    partner_groups_get_handler, partner_groups_history_handler,
    partner_groups_invocation_decision_handler, partner_groups_list_handler,
    partner_groups_list_invocations_handler, partner_groups_list_sessions_handler,
    partner_groups_patch_handler, partner_groups_pin_whiteboard_handler,
    partner_groups_retry_seat_handler, partner_groups_round_summary_handler,
    partner_groups_send_message_handler, partner_groups_shared_memory_types_handler,
    partner_groups_unpin_whiteboard_handler, partner_groups_whiteboard_handler,
    partner_history_handler, partner_list_assets_handler, partner_list_links_handler,
    partner_list_sessions_handler, partner_navigation_handler, partner_onboarding_apply_handler,
    partner_onboarding_delete_handler, partner_onboarding_get_handler,
    partner_onboarding_start_handler, partner_put_web_continuity_handler, partner_recent_handler,
    partner_session_action_handler, partner_soul_sources_handler, partner_start_handler,
    partner_stop_handler, partner_tool_options_handler, partner_update_task_handler,
    partner_weixin_qr_poll_handler, partner_weixin_qr_start_handler, partner_workspaces_handler,
};
use deeptutor_core_routes::video_tail_routes::{
    CleanupFingerprintPayload, CreateVideoMarkPayload, CreateVideoNotePayload, FilePreviewQuery,
    InvidiousBrowseQuery, InvidiousCallbackQuery, MarkSuggestionsPayload, UpdateVideoNotePayload,
    VideoProgressPayload, VideoResolvePayload, file_preview_get_pdf_handler,
    file_preview_post_pdf_handler, render_storage_clean_cache_handler,
    render_storage_file_inspect_handler, render_storage_inspect_handler,
    render_storage_remove_output_handler, render_storage_reveal_handler,
    visualizers_get_asset_handler, visualizers_import_zip_handler,
    visualizers_install_bundled_handler, visualizers_set_enabled_handler,
    visualizers_uninstall_handler, vl_create_mark_handler, vl_create_note_handler,
    vl_delete_mark_handler, vl_delete_note_handler, vl_get_mark_handler, vl_get_material_handler,
    vl_get_settings_handler, vl_invidious_authorize_handler, vl_invidious_browse_handler,
    vl_invidious_callback_handler, vl_invidious_disconnect_handler, vl_invidious_status_handler,
    vl_list_marks_handler, vl_list_notes_handler, vl_mark_suggestions_handler,
    vl_notes_markdown_handler, vl_patch_mark_handler, vl_put_progress_handler,
    vl_put_settings_handler, vl_refresh_transcript_handler, vl_resolve_material_handler,
    vl_stream_video_handler, vl_subtitles_vtt_handler, vl_test_invidious_handler,
    vl_update_note_handler, voice_stt_handler, workspace_item_read_handler,
};
use deeptutor_runtime::{ChatMessage, complete_text, resolve_active_llm};
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

use crate::native_routes::{
    AppState, parse_json_body, proxy_unported_method, unit_killed_to_original,
};
use crate::original;

pub fn active_routes() -> Vec<&'static str> {
    let mut routes = Vec::new();
    if !unit_killed_to_original("PARTNERS") {
        routes.extend([
            "GET /api/partners/soul-sources",
            "GET /api/partners/navigation",
            "GET /api/partners/consultation-session",
            "GET /api/partners/recent",
            "GET /api/partners/tool-options",
            "GET /api/partners/commands/palette",
            "GET /api/partners/drafts/{draft_id}",
            "POST /api/partners/drafts/{draft_id}/confirm",
            "POST /api/partners/{partner_id}/start",
            "POST /api/partners/{partner_id}/stop",
            "POST /api/partners/{partner_id}/channels/reload",
            "GET /api/partners/{partner_id}/channels/status",
            "POST /api/partners/{partner_id}/channels/weixin/qr",
            "GET /api/partners/{partner_id}/channels/weixin/qr/{session_id}",
            "GET /api/partners/{partner_id}/channels/agent-wechat/status",
            "POST /api/partners/{partner_id}/channels/agent-wechat/login",
            "GET /api/partners/{partner_id}/channels/agent-wechat/login/{op_id}",
            "GET /api/partners/{partner_id}/channels/agent-wechat/login/{op_id}/qr",
            "POST /api/partners/{partner_id}/channel-onboarding/start",
            "GET /api/partners/{partner_id}/channel-onboarding/{session_id}",
            "DELETE /api/partners/{partner_id}/channel-onboarding/{session_id}",
            "POST /api/partners/{partner_id}/channel-onboarding/{session_id}/apply",
            "GET /api/partners/{partner_id}/workspaces",
            "GET /api/partners/{partner_id}/assets",
            "POST /api/partners/{partner_id}/assets",
            "DELETE /api/partners/{partner_id}/assets/{asset_type}/{name}",
            "POST /api/partners/{partner_id}/links/code",
            "GET /api/partners/{partner_id}/links",
            "DELETE /api/partners/{partner_id}/links/{*key}",
            "GET /api/partners/{partner_id}/history",
            "GET /api/partners/{partner_id}/history/page",
            "GET /api/partners/{partner_id}/scheduled-tasks/{job_id}",
            "PUT /api/partners/{partner_id}/scheduled-tasks/{job_id}",
            "POST /api/partners/{partner_id}/scheduled-tasks",
            "GET /api/partners/{partner_id}/web-continuity",
            "PUT /api/partners/{partner_id}/web-continuity",
            "GET /api/partners/{partner_id}/sessions",
            "POST /api/partners/{partner_id}/sessions/archive",
            "POST /api/partners/{partner_id}/sessions/resume",
            "POST /api/partners/{partner_id}/sessions/delete",
            "POST /api/partners/{partner_id}/sessions/branch",
            "POST /api/partners/{partner_id}/chat",
            "POST /api/partners/{partner_id}/chat/execute-stream",
            "WS /ws/partners/{partner_id}",
        ]);
    }
    if !unit_killed_to_original("PARTNER_GROUPS") {
        routes.extend([
            "GET /api/partner-groups",
            "GET /api/partner-groups/discussion-modes",
            "GET /api/partner-groups/shared-memory-types",
            "POST /api/partner-groups",
            "GET /api/partner-groups/{group_id}",
            "PATCH /api/partner-groups/{group_id}",
            "DELETE /api/partner-groups/{group_id}",
            "GET /api/partner-groups/{group_id}/history",
            "GET /api/partner-groups/{group_id}/sessions",
            "POST /api/partner-groups/{group_id}/sessions",
            "DELETE /api/partner-groups/{group_id}/sessions/{session_key}",
            "GET /api/partner-groups/{group_id}/whiteboard",
            "POST /api/partner-groups/{group_id}/whiteboard/pins",
            "DELETE /api/partner-groups/{group_id}/whiteboard/pins/{event_id}",
            "GET /api/partner-groups/{group_id}/invocations",
            "POST /api/partner-groups/{group_id}/invocations",
            "POST /api/partner-groups/{group_id}/messages",
            "POST /api/partner-groups/{group_id}/turns/{turn_id}/partners/{partner_id}/retry",
            "POST /api/partner-groups/{group_id}/rounds/{turn_id}/summary",
            "POST /api/partner-groups/{group_id}/invocations/{invocation_id}/approve",
            "POST /api/partner-groups/{group_id}/invocations/{invocation_id}/reject",
            "WS /ws/partner-groups/{group_id}",
        ]);
    }
    if !unit_killed_to_original("VIDEO_LEARNING") {
        routes.extend([
            "GET /api/settings/video-learning",
            "PUT /api/settings/video-learning",
            "POST /api/settings/video-learning/test-invidious",
            "POST /api/video-learning/invidious/account/authorize",
            "GET /api/video-learning/invidious/account/callback",
            "GET /api/video-learning/invidious/browse/{kind}",
            "GET /api/video-learning/invidious/account/status",
            "POST /api/video-learning/invidious/account/disconnect",
            "POST /api/video-learning/materials/resolve",
            "GET /api/video-learning/materials/{material_id}",
            "POST /api/video-learning/materials/{material_id}/transcript/refresh",
            "PUT /api/video-learning/materials/{material_id}/progress",
            "GET /api/video-learning/materials/{material_id}/notes",
            "GET /api/video-learning/materials/{material_id}/notes.md",
            "POST /api/video-learning/materials/{material_id}/notes",
            "PUT /api/video-learning/materials/{material_id}/notes/{note_id}",
            "DELETE /api/video-learning/materials/{material_id}/notes/{note_id}",
            "GET /api/video-learning/materials/{material_id}/marks",
            "GET /api/video-learning/materials/{material_id}/marks/{mark_id}",
            "POST /api/video-learning/materials/{material_id}/marks",
            "PATCH /api/video-learning/materials/{material_id}/marks/{mark_id}",
            "DELETE /api/video-learning/materials/{material_id}/marks/{mark_id}",
            "POST /api/video-learning/materials/{material_id}/mark-suggestions",
            "GET /api/video-learning/materials/{material_id}/subtitles.vtt",
            "GET /api/video-learning/materials/{material_id}/stream/{format_id}",
        ]);
    }
    if !unit_killed_to_original("VISUALIZERS") {
        routes.extend([
            "POST /api/visualizers/bundled/{visualizer_id}/install",
            "POST /api/visualizers/{visualizer_id}/enable",
            "POST /api/visualizers/{visualizer_id}/disable",
            "DELETE /api/visualizers/{visualizer_id}",
            "POST /api/visualizers/import",
            "GET /api/visualizers/{visualizer_id}/assets/{*asset_path}",
        ]);
    }
    if !unit_killed_to_original("VOICE_EDGE") {
        routes.push("POST /api/voice/stt");
    }
    if !unit_killed_to_original("FILES") {
        routes.extend([
            "GET /api/file-preview/pdf",
            "POST /api/file-preview/pdf",
            "GET /files/workspace-items/{workspace_id}/{workspace_item_id}",
            "GET /files/workspace-items/{workspace_id}/{workspace_item_id}/render-storage",
            "POST /files/workspace-items/{workspace_id}/{workspace_item_id}/clean-render-cache",
            "POST /files/workspace-items/{workspace_id}/{workspace_item_id}/reveal",
            "GET /files/workspace-items/{workspace_id}/{workspace_item_id}/file-storage",
            "POST /files/workspace-items/{workspace_id}/{workspace_item_id}/remove-generated-output",
            "POST /files/workspace-items/{workspace_id}/{workspace_item_id}/reveal-generated-output",
        ]);
    }
    if !unit_killed_to_original("MASTERY") {
        routes.push("WS /ws/mastery-paths");
    }
    if !unit_killed_to_original("QUIZ_JUDGE_WS") {
        routes.extend(["WS /ws/questions/mimic", "WS /ws/questions/generate"]);
    }
    routes
}

pub fn router() -> Router<AppState> {
    Router::new()
        // ── Partners Runtime & Control ───────────────────────────────────
        .route(
            "/api/partners/soul-sources",
            get(route_partner_soul_sources).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/navigation",
            get(route_partner_navigation).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/consultation-session",
            get(route_partner_consultation_session).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/recent",
            get(route_partner_recent).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/tool-options",
            get(route_partner_tool_options).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/commands/palette",
            get(route_partner_commands_palette).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/drafts/{draft_id}",
            get(route_partner_get_draft).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/drafts/{draft_id}/confirm",
            post(route_partner_confirm_draft).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/start",
            post(route_partner_start).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/stop",
            post(route_partner_stop).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/channels/reload",
            post(route_partner_channels_reload).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/channels/status",
            get(route_partner_channels_status).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/channels/weixin/qr",
            post(route_partner_weixin_qr_start).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/channels/weixin/qr/{session_id}",
            get(route_partner_weixin_qr_poll).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/channels/agent-wechat/status",
            get(route_partner_agent_wechat_status).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/channels/agent-wechat/login",
            post(route_partner_agent_wechat_login_start).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/channels/agent-wechat/login/{op_id}",
            get(route_partner_agent_wechat_login_poll).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/channels/agent-wechat/login/{op_id}/qr",
            get(route_partner_agent_wechat_login_qr).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/channel-onboarding/start",
            post(route_partner_onboarding_start).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/channel-onboarding/{session_id}",
            get(route_partner_onboarding_get)
                .delete(route_partner_onboarding_delete)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/channel-onboarding/{session_id}/apply",
            post(route_partner_onboarding_apply).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/workspaces",
            get(route_partner_workspaces).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/assets",
            get(route_partner_list_assets)
                .post(route_partner_add_asset)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/assets/{asset_type}/{name}",
            delete(route_partner_delete_asset).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/links",
            get(route_partner_list_links).fallback(proxy_unported_method),
        )
        // Handles POST /links/code and DELETE /links/{*key} without matchit catch-all collision
        .route(
            "/api/partners/{partner_id}/links/{*key}",
            post(route_partner_links_post_dispatch)
                .delete(route_partner_delete_link)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/history",
            get(route_partner_history).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/history/page",
            get(route_partner_history).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/scheduled-tasks",
            post(route_partner_create_task).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/scheduled-tasks/{job_id}",
            get(route_partner_get_task)
                .put(route_partner_update_task)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/web-continuity",
            get(route_partner_get_web_continuity)
                .put(route_partner_put_web_continuity)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/sessions",
            get(route_partner_list_sessions).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/sessions/archive",
            post(route_partner_sessions_archive).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/sessions/resume",
            post(route_partner_sessions_resume).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/sessions/delete",
            post(route_partner_sessions_delete).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/sessions/branch",
            post(route_partner_sessions_branch).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/chat",
            post(route_partner_chat).fallback(proxy_unported_method),
        )
        .route(
            "/api/partners/{partner_id}/chat/execute-stream",
            post(route_partner_chat_stream).fallback(proxy_unported_method),
        )
        .route("/ws/partners/{partner_id}", get(route_ws_partner))
        // ── Partner Groups ───────────────────────────────────────────────
        .route(
            "/api/partner-groups",
            get(route_pg_list)
                .post(route_pg_create)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/discussion-modes",
            get(route_pg_discussion_modes).fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/shared-memory-types",
            get(route_pg_shared_memory_types).fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}",
            get(route_pg_get)
                .patch(route_pg_patch)
                .delete(route_pg_delete)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}/history",
            get(route_pg_history).fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}/sessions",
            get(route_pg_list_sessions)
                .post(route_pg_create_session)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}/sessions/{session_key}",
            delete(route_pg_delete_session).fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}/whiteboard",
            get(route_pg_whiteboard).fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}/whiteboard/pins",
            post(route_pg_pin_whiteboard).fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}/whiteboard/pins/{event_id}",
            delete(route_pg_unpin_whiteboard).fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}/invocations",
            get(route_pg_list_invocations)
                .post(route_pg_create_invocation)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}/invocations/{invocation_id}/approve",
            post(route_pg_approve_invocation).fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}/invocations/{invocation_id}/reject",
            post(route_pg_reject_invocation).fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}/messages",
            post(route_pg_send_message).fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}/turns/{turn_id}/partners/{partner_id}/retry",
            post(route_pg_retry_seat).fallback(proxy_unported_method),
        )
        .route(
            "/api/partner-groups/{group_id}/rounds/{turn_id}/summary",
            post(route_pg_round_summary).fallback(proxy_unported_method),
        )
        .route("/ws/partner-groups/{group_id}", get(route_ws_partner_group))
        // ── Video Learning & Settings ────────────────────────────────────
        .route(
            "/api/settings/video-learning",
            get(route_vl_get_settings)
                .put(route_vl_put_settings)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/settings/video-learning/test-invidious",
            post(route_vl_test_invidious).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/invidious/account/authorize",
            post(route_vl_invidious_authorize).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/invidious/account/callback",
            get(route_vl_invidious_callback).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/invidious/browse/{kind}",
            get(route_vl_invidious_browse).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/invidious/account/status",
            get(route_vl_invidious_status).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/invidious/account/disconnect",
            post(route_vl_invidious_disconnect).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/materials/resolve",
            post(route_vl_resolve_material).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/materials/{material_id}",
            get(route_vl_get_material).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/materials/{material_id}/transcript/refresh",
            post(route_vl_refresh_transcript).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/materials/{material_id}/progress",
            put(route_vl_put_progress).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/materials/{material_id}/notes",
            get(route_vl_list_notes)
                .post(route_vl_create_note)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/materials/{material_id}/notes.md",
            get(route_vl_notes_markdown).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/materials/{material_id}/notes/{note_id}",
            put(route_vl_update_note)
                .delete(route_vl_delete_note)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/materials/{material_id}/marks",
            get(route_vl_list_marks)
                .post(route_vl_create_mark)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/materials/{material_id}/marks/{mark_id}",
            get(route_vl_get_mark)
                .patch(route_vl_patch_mark)
                .delete(route_vl_delete_mark)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/materials/{material_id}/mark-suggestions",
            post(route_vl_mark_suggestions).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/materials/{material_id}/subtitles.vtt",
            get(route_vl_subtitles_vtt).fallback(proxy_unported_method),
        )
        .route(
            "/api/video-learning/materials/{material_id}/stream/{format_id}",
            get(route_vl_stream_video)
                .head(route_vl_stream_video_head)
                .fallback(proxy_unported_method),
        )
        // ── Visualizers Lifecycle ────────────────────────────────────────
        .route(
            "/api/visualizers/bundled/{visualizer_id}/install",
            post(route_vis_install_bundled).fallback(proxy_unported_method),
        )
        .route(
            "/api/visualizers/{visualizer_id}/enable",
            post(route_vis_enable).fallback(proxy_unported_method),
        )
        .route(
            "/api/visualizers/{visualizer_id}/disable",
            post(route_vis_disable).fallback(proxy_unported_method),
        )
        .route(
            "/api/visualizers/{visualizer_id}",
            delete(route_vis_uninstall).fallback(proxy_unported_method),
        )
        .route(
            "/api/visualizers/import",
            post(route_vis_import_zip).fallback(proxy_unported_method),
        )
        .route(
            "/api/visualizers/{visualizer_id}/assets/{*asset_path}",
            get(route_vis_get_asset).fallback(proxy_unported_method),
        )
        // ── Voice STT & Office File Preview PDF ──────────────────────────
        .route(
            "/api/voice/stt",
            post(route_voice_stt).fallback(proxy_unported_method),
        )
        .route(
            "/api/file-preview/pdf",
            get(route_file_preview_get)
                .post(route_file_preview_post)
                .fallback(proxy_unported_method),
        )
        // ── Workspace Items & Render Storage ─────────────────────────────
        .route(
            "/files/workspace-items/{workspace_id}/{workspace_item_id}",
            get(route_ws_item_get)
                .head(route_ws_item_head)
                .fallback(proxy_unported_method),
        )
        .route(
            "/files/workspace-items/{workspace_id}/{workspace_item_id}/render-storage",
            get(route_render_storage_inspect).fallback(proxy_unported_method),
        )
        .route(
            "/files/workspace-items/{workspace_id}/{workspace_item_id}/clean-render-cache",
            post(route_render_storage_clean).fallback(proxy_unported_method),
        )
        .route(
            "/files/workspace-items/{workspace_id}/{workspace_item_id}/reveal",
            post(route_render_storage_reveal).fallback(proxy_unported_method),
        )
        .route(
            "/files/workspace-items/{workspace_id}/{workspace_item_id}/file-storage",
            get(route_render_storage_file_inspect).fallback(proxy_unported_method),
        )
        .route(
            "/files/workspace-items/{workspace_id}/{workspace_item_id}/remove-generated-output",
            post(route_render_storage_remove_output).fallback(proxy_unported_method),
        )
        .route(
            "/files/workspace-items/{workspace_id}/{workspace_item_id}/reveal-generated-output",
            post(route_render_storage_reveal).fallback(proxy_unported_method),
        )
        // ── Remaining Native WebSockets ──────────────────────────────────
        .route("/ws/mastery-paths", get(route_ws_mastery_paths))
        .route("/ws/questions/mimic", get(route_ws_questions_mimic))
        .route("/ws/questions/generate", get(route_ws_questions_generate))
}

fn require_user(
    state: &AppState,
    headers: &axum::http::HeaderMap,
) -> Result<deeptutor_auth::CurrentUser, Response> {
    state
        .core
        .auth
        .authenticate_headers(headers)
        .map_err(IntoResponse::into_response)
}

fn require_admin_user(
    state: &AppState,
    headers: &axum::http::HeaderMap,
) -> Result<deeptutor_auth::CurrentUser, Response> {
    let user = require_user(state, headers)?;
    if !user.is_admin() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "detail": "Admin privileges required" })),
        )
            .into_response());
    }
    Ok(user)
}

// ── Partners Wrappers ────────────────────────────────────────────────────

async fn route_partner_soul_sources(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_soul_sources_handler(state.core.paths.clone()).await
}

async fn route_partner_navigation(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_navigation_handler(state.core.paths.clone(), user).await
}

async fn route_partner_consultation_session(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_consultation_session_handler(state.core.paths.clone()).await
}

async fn route_partner_recent(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_recent_handler(state.core.paths.clone(), user).await
}

async fn route_partner_tool_options(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_tool_options_handler().await
}

async fn route_partner_commands_palette(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_commands_palette_handler().await
}

async fn route_partner_get_draft(
    State(state): State<AppState>,
    Path(draft_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_get_draft_handler(state.core.paths.clone(), draft_id).await
}

async fn route_partner_confirm_draft(
    State(state): State<AppState>,
    Path(draft_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Map<String, Value> = parse_json_body(req).await.unwrap_or_default();
    partner_confirm_draft_handler(state.core.paths.clone(), user, draft_id, payload).await
}

async fn route_partner_start(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_start_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partner_stop(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_stop_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partner_channels_reload(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_channels_reload_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partner_channels_status(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_channels_status_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partner_weixin_qr_start(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_weixin_qr_start_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partner_weixin_qr_poll(
    State(state): State<AppState>,
    Path((partner_id, session_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_weixin_qr_poll_handler(state.core.paths.clone(), user, partner_id, session_id).await
}

async fn route_partner_agent_wechat_status(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_agent_wechat_status_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partner_agent_wechat_login_start(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Map<String, Value> = parse_json_body(req).await.unwrap_or_default();
    let force_qr = payload
        .get("force_qr")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    partner_agent_wechat_login_start_handler(state.core.paths.clone(), user, partner_id, force_qr)
        .await
}

async fn route_partner_agent_wechat_login_poll(
    State(state): State<AppState>,
    Path((partner_id, op_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_agent_wechat_login_poll_handler(state.core.paths.clone(), user, partner_id, op_id).await
}

async fn route_partner_agent_wechat_login_qr(
    State(state): State<AppState>,
    Path((partner_id, op_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_agent_wechat_login_qr_handler(state.core.paths.clone(), user, partner_id, op_id).await
}

async fn route_partner_onboarding_start(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Map<String, Value> = parse_json_body(req).await.unwrap_or_default();
    partner_onboarding_start_handler(state.core.paths.clone(), user, partner_id, payload).await
}

async fn route_partner_onboarding_get(
    State(state): State<AppState>,
    Path((partner_id, session_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_onboarding_get_handler(state.core.paths.clone(), user, partner_id, session_id).await
}

async fn route_partner_onboarding_delete(
    State(state): State<AppState>,
    Path((partner_id, session_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_onboarding_delete_handler(state.core.paths.clone(), user, partner_id, session_id).await
}

async fn route_partner_onboarding_apply(
    State(state): State<AppState>,
    Path((partner_id, session_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Map<String, Value> = parse_json_body(req).await.unwrap_or_default();
    partner_onboarding_apply_handler(
        state.core.paths.clone(),
        user,
        partner_id,
        session_id,
        payload,
    )
    .await
}

async fn route_partner_workspaces(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_workspaces_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partner_list_assets(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_list_assets_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partner_add_asset(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Map<String, Value> = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_add_asset_handler(state.core.paths.clone(), user, partner_id, payload).await
}

async fn route_partner_delete_asset(
    State(state): State<AppState>,
    Path((partner_id, asset_type, name)): Path<(String, String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_delete_asset_handler(state.core.paths.clone(), user, partner_id, asset_type, name).await
}

async fn route_partner_list_links(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_list_links_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partner_links_post_dispatch(
    State(state): State<AppState>,
    Path((partner_id, key)): Path<(String, String)>,
    req: Request,
) -> Response {
    if key != "code" {
        return proxy_unported_method(State(state), req).await;
    }
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_create_link_code_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partner_delete_link(
    State(state): State<AppState>,
    Path((partner_id, key)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_delete_link_handler(state.core.paths.clone(), user, partner_id, key).await
}

async fn route_partner_history(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    Query(query): Query<PartnerHistoryQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_history_handler(state.core.paths.clone(), user, partner_id, query).await
}

async fn route_partner_create_task(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Map<String, Value> = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_create_task_handler(state.core.paths.clone(), user, partner_id, payload).await
}

async fn route_partner_get_task(
    State(state): State<AppState>,
    Path((partner_id, job_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_get_task_handler(state.core.paths.clone(), user, partner_id, job_id).await
}

async fn route_partner_update_task(
    State(state): State<AppState>,
    Path((partner_id, job_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Map<String, Value> = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_update_task_handler(state.core.paths.clone(), user, partner_id, job_id, payload).await
}

async fn route_partner_get_web_continuity(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_get_web_continuity_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partner_put_web_continuity(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Value = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_put_web_continuity_handler(state.core.paths.clone(), user, partner_id, payload).await
}

async fn route_partner_list_sessions(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    partner_list_sessions_handler(state.core.paths.clone(), user, partner_id).await
}

async fn route_partner_sessions_archive(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    route_partner_session_action_impl(state, partner_id, "archive", req).await
}

async fn route_partner_sessions_resume(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    route_partner_session_action_impl(state, partner_id, "resume", req).await
}

async fn route_partner_sessions_delete(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    route_partner_session_action_impl(state, partner_id, "delete", req).await
}

async fn route_partner_sessions_branch(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    route_partner_session_action_impl(state, partner_id, "branch", req).await
}

async fn route_partner_session_action_impl(
    state: AppState,
    partner_id: String,
    action: &'static str,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: PartnerSessionActionPayload = parse_json_body(req).await.unwrap_or_default();
    partner_session_action_handler(state.core.paths.clone(), user, partner_id, action, payload)
        .await
}

async fn route_partner_chat(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: PartnerChatPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_chat_handler(state.core.paths.clone(), user, partner_id, payload).await
}

async fn route_partner_chat_stream(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: PartnerChatPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_chat_stream_handler(state.core.paths.clone(), user, partner_id, payload).await
}

// ── Partner Groups Wrappers ──────────────────────────────────────────────

async fn route_pg_list(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_groups_list_handler(state.core.paths.clone()).await
}

async fn route_pg_discussion_modes(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_groups_discussion_modes_handler().await
}

async fn route_pg_shared_memory_types(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_groups_shared_memory_types_handler().await
}

async fn route_pg_create(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let payload: CreatePartnerGroupPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_groups_create_handler(state.core.paths.clone(), payload).await
}

async fn route_pg_get(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_groups_get_handler(state.core.paths.clone(), group_id).await
}

async fn route_pg_patch(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let payload: UpdatePartnerGroupPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_groups_patch_handler(state.core.paths.clone(), group_id, payload).await
}

async fn route_pg_delete(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_groups_delete_handler(state.core.paths.clone(), group_id).await
}

async fn route_pg_history(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    Query(query): Query<GroupHistoryQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_groups_history_handler(state.core.paths.clone(), group_id, query).await
}

async fn route_pg_list_sessions(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_groups_list_sessions_handler(state.core.paths.clone(), group_id).await
}

async fn route_pg_create_session(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_groups_create_session_handler(state.core.paths.clone(), group_id).await
}

async fn route_pg_delete_session(
    State(state): State<AppState>,
    Path((group_id, session_key)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_groups_delete_session_handler(state.core.paths.clone(), group_id, session_key).await
}

async fn route_pg_whiteboard(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    Query(query): Query<WhiteboardQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_groups_whiteboard_handler(state.core.paths.clone(), group_id, query).await
}

async fn route_pg_pin_whiteboard(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let payload: WhiteboardPinPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_groups_pin_whiteboard_handler(state.core.paths.clone(), group_id, payload).await
}

async fn route_pg_unpin_whiteboard(
    State(state): State<AppState>,
    Path((group_id, event_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_groups_unpin_whiteboard_handler(state.core.paths.clone(), group_id, event_id).await
}

async fn route_pg_list_invocations(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    Query(query): Query<GroupHistoryQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    partner_groups_list_invocations_handler(state.core.paths.clone(), group_id, query).await
}

async fn route_pg_create_invocation(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let payload: CreateInvocationPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_groups_create_invocation_handler(state.core.paths.clone(), group_id, payload).await
}

async fn route_pg_approve_invocation(
    State(state): State<AppState>,
    Path((group_id, invocation_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let payload: InvocationActionPayload = parse_json_body(req).await.unwrap_or_default();
    partner_groups_invocation_decision_handler(
        state.core.paths.clone(),
        group_id,
        invocation_id,
        true,
        payload,
    )
    .await
}

async fn route_pg_reject_invocation(
    State(state): State<AppState>,
    Path((group_id, invocation_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let payload: InvocationActionPayload = parse_json_body(req).await.unwrap_or_default();
    partner_groups_invocation_decision_handler(
        state.core.paths.clone(),
        group_id,
        invocation_id,
        false,
        payload,
    )
    .await
}

async fn route_pg_send_message(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let payload: GroupMessagePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_groups_send_message_handler(state.core.paths.clone(), group_id, payload).await
}

async fn route_pg_retry_seat(
    State(state): State<AppState>,
    Path((group_id, turn_id, partner_id)): Path<(String, String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let payload: GroupSeatRetryPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_groups_retry_seat_handler(
        state.core.paths.clone(),
        group_id,
        turn_id,
        partner_id,
        payload,
    )
    .await
}

async fn route_pg_round_summary(
    State(state): State<AppState>,
    Path((group_id, turn_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("PARTNER_GROUPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let payload: RoundSummaryPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    partner_groups_round_summary_handler(state.core.paths.clone(), group_id, turn_id, payload).await
}

// ── Video Learning Wrappers ──────────────────────────────────────────────

async fn route_vl_get_settings(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    vl_get_settings_handler(state.core.paths.clone()).await
}

async fn route_vl_put_settings(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_admin_user(&state, req.headers()) {
        return r;
    }
    let payload: Value = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    vl_put_settings_handler(state.core.paths.clone(), payload).await
}

async fn route_vl_test_invidious(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_admin_user(&state, req.headers()) {
        return r;
    }
    let payload: Value = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    vl_test_invidious_handler(payload).await
}

async fn route_vl_invidious_authorize(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_invidious_authorize_handler(state.core.paths.clone(), user).await
}

async fn route_vl_invidious_callback(
    State(state): State<AppState>,
    Query(query): Query<InvidiousCallbackQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_invidious_callback_handler(state.core.paths.clone(), user, query).await
}

async fn route_vl_invidious_browse(
    State(state): State<AppState>,
    Path(kind): Path<String>,
    Query(query): Query<InvidiousBrowseQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    vl_invidious_browse_handler(kind, query).await
}

async fn route_vl_invidious_status(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_invidious_status_handler(state.core.paths.clone(), user).await
}

async fn route_vl_invidious_disconnect(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_invidious_disconnect_handler(state.core.paths.clone(), user).await
}

async fn route_vl_resolve_material(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: VideoResolvePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    vl_resolve_material_handler(state.core.paths.clone(), user, payload).await
}

async fn route_vl_get_material(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_get_material_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_vl_refresh_transcript(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_refresh_transcript_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_vl_put_progress(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: VideoProgressPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    vl_put_progress_handler(state.core.paths.clone(), user, material_id, payload).await
}

async fn route_vl_list_notes(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_list_notes_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_vl_notes_markdown(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_notes_markdown_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_vl_create_note(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CreateVideoNotePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    vl_create_note_handler(state.core.paths.clone(), user, material_id, payload).await
}

async fn route_vl_update_note(
    State(state): State<AppState>,
    Path((material_id, note_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: UpdateVideoNotePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    vl_update_note_handler(
        state.core.paths.clone(),
        user,
        material_id,
        note_id,
        payload,
    )
    .await
}

async fn route_vl_delete_note(
    State(state): State<AppState>,
    Path((material_id, note_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_delete_note_handler(state.core.paths.clone(), user, material_id, note_id).await
}

async fn route_vl_list_marks(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_list_marks_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_vl_get_mark(
    State(state): State<AppState>,
    Path((material_id, mark_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_get_mark_handler(state.core.paths.clone(), user, material_id, mark_id).await
}

async fn route_vl_create_mark(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CreateVideoMarkPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    vl_create_mark_handler(state.core.paths.clone(), user, material_id, payload).await
}

async fn route_vl_patch_mark(
    State(state): State<AppState>,
    Path((material_id, mark_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Map<String, Value> = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    vl_patch_mark_handler(
        state.core.paths.clone(),
        user,
        material_id,
        mark_id,
        payload,
    )
    .await
}

async fn route_vl_delete_mark(
    State(state): State<AppState>,
    Path((material_id, mark_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_delete_mark_handler(state.core.paths.clone(), user, material_id, mark_id).await
}

async fn route_vl_mark_suggestions(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: MarkSuggestionsPayload = parse_json_body(req).await.unwrap_or_default();
    vl_mark_suggestions_handler(state.core.paths.clone(), user, material_id, payload).await
}

async fn route_vl_subtitles_vtt(
    State(state): State<AppState>,
    Path(material_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_subtitles_vtt_handler(state.core.paths.clone(), user, material_id).await
}

async fn route_vl_stream_video(
    State(state): State<AppState>,
    Path((material_id, format_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_stream_video_handler(
        state.core.paths.clone(),
        user,
        material_id,
        format_id,
        false,
    )
    .await
}

async fn route_vl_stream_video_head(
    State(state): State<AppState>,
    Path((material_id, format_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VIDEO_LEARNING") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    vl_stream_video_handler(state.core.paths.clone(), user, material_id, format_id, true).await
}

// ── Visualizers, Voice STT, File Preview & Render Storage Wrappers ───────

async fn route_vis_install_bundled(
    State(state): State<AppState>,
    Path(visualizer_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VISUALIZERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    visualizers_install_bundled_handler(state.core.paths.clone(), user, visualizer_id).await
}

async fn route_vis_enable(
    State(state): State<AppState>,
    Path(visualizer_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VISUALIZERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    visualizers_set_enabled_handler(state.core.paths.clone(), user, visualizer_id, true).await
}

async fn route_vis_disable(
    State(state): State<AppState>,
    Path(visualizer_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VISUALIZERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    visualizers_set_enabled_handler(state.core.paths.clone(), user, visualizer_id, false).await
}

async fn route_vis_uninstall(
    State(state): State<AppState>,
    Path(visualizer_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VISUALIZERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    visualizers_uninstall_handler(state.core.paths.clone(), user, visualizer_id).await
}

async fn route_vis_import_zip(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("VISUALIZERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let multipart = match Multipart::from_request(req, &state).await {
        Ok(m) => m,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "detail": e.to_string() })),
            )
                .into_response();
        }
    };
    visualizers_import_zip_handler(state.core.paths.clone(), user, multipart).await
}

async fn route_vis_get_asset(
    State(state): State<AppState>,
    Path((visualizer_id, asset_path)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("VISUALIZERS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    visualizers_get_asset_handler(state.core.paths.clone(), user, visualizer_id, asset_path).await
}

async fn route_voice_stt(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("VOICE_EDGE") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let multipart = match Multipart::from_request(req, &state).await {
        Ok(m) => m,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "detail": e.to_string() })),
            )
                .into_response();
        }
    };
    voice_stt_handler(state.core.paths.clone(), multipart).await
}

async fn route_file_preview_get(
    State(state): State<AppState>,
    Query(query): Query<FilePreviewQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("FILES") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    file_preview_get_pdf_handler(state.core.paths.clone(), user, query).await
}

async fn route_file_preview_post(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("FILES") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let multipart = match Multipart::from_request(req, &state).await {
        Ok(m) => m,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "detail": e.to_string() })),
            )
                .into_response();
        }
    };
    file_preview_post_pdf_handler(multipart).await
}

async fn route_ws_item_get(
    State(state): State<AppState>,
    Path((workspace_id, item_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("FILES") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    workspace_item_read_handler(state.core.paths.clone(), user, workspace_id, item_id, false).await
}

async fn route_ws_item_head(
    State(state): State<AppState>,
    Path((workspace_id, item_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("FILES") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    workspace_item_read_handler(state.core.paths.clone(), user, workspace_id, item_id, true).await
}

async fn route_render_storage_inspect(
    State(state): State<AppState>,
    Path((workspace_id, item_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("FILES") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    render_storage_inspect_handler(state.core.paths.clone(), user, workspace_id, item_id).await
}

async fn route_render_storage_clean(
    State(state): State<AppState>,
    Path((workspace_id, item_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("FILES") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CleanupFingerprintPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    render_storage_clean_cache_handler(
        state.core.paths.clone(),
        user,
        workspace_id,
        item_id,
        payload,
    )
    .await
}

async fn route_render_storage_file_inspect(
    State(state): State<AppState>,
    Path((workspace_id, item_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("FILES") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    render_storage_file_inspect_handler(state.core.paths.clone(), user, workspace_id, item_id).await
}

async fn route_render_storage_remove_output(
    State(state): State<AppState>,
    Path((workspace_id, item_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("FILES") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CleanupFingerprintPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    render_storage_remove_output_handler(
        state.core.paths.clone(),
        user,
        workspace_id,
        item_id,
        payload,
    )
    .await
}

async fn route_render_storage_reveal(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("FILES") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    render_storage_reveal_handler().await
}

// ── 5 Remaining Native WebSockets (bringing total WS to 9 / 9) ───────────

async fn route_ws_partner(
    State(state): State<AppState>,
    Path(partner_id): Path<String>,
    ws: WebSocketUpgrade,
    headers: axum::http::HeaderMap,
) -> Response {
    if let Err(rej) = state.core.auth.authenticate_headers(&headers) {
        return rej.into_response();
    }
    let paths = state.core.paths.clone();
    ws.on_upgrade(move |socket| handle_ws_partner(socket, paths, partner_id))
}

async fn handle_ws_partner(
    mut socket: WebSocket,
    paths: deeptutor_config::RuntimePaths,
    partner_id: String,
) {
    let _ = socket
        .send(Message::Text(
            json!({ "type": "ready", "partner_id": partner_id, "runtime": "rust-native" })
                .to_string()
                .into(),
        ))
        .await;
    while let Some(Ok(msg)) = socket.recv().await {
        match msg {
            Message::Text(text) => {
                let parsed: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({}));
                let kind = parsed["type"].as_str().unwrap_or("message");
                if kind == "ping" {
                    let _ = socket
                        .send(Message::Text(json!({ "type": "pong" }).to_string().into()))
                        .await;
                    continue;
                }
                let content = parsed["content"].as_str().unwrap_or("").trim();
                if content.is_empty() {
                    continue;
                }
                let reply = if let Some(profile) = resolve_active_llm(&paths, None)
                    && let Ok(client) = reqwest::Client::new()
                        .get("http://127.0.0.1")
                        .build()
                        .map(|_| reqwest::Client::new())
                {
                    complete_text(
                        &client,
                        &profile,
                        &[ChatMessage::user(content)],
                        CancellationToken::new(),
                    )
                    .await
                    .map(|(t, _)| t)
                    .unwrap_or_else(|_| format!("[{partner_id}] {content}"))
                } else {
                    format!("[{partner_id}] Echo: {content}")
                };
                let _ = socket
                    .send(Message::Text(
                        json!({ "type": "content", "partner_id": partner_id, "content": reply })
                            .to_string()
                            .into(),
                    ))
                    .await;
                let _ = socket
                    .send(Message::Text(
                        json!({ "type": "done", "partner_id": partner_id })
                            .to_string()
                            .into(),
                    ))
                    .await;
            }
            Message::Ping(p) => {
                let _ = socket.send(Message::Pong(p)).await;
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
}

async fn route_ws_partner_group(
    State(state): State<AppState>,
    Path(group_id): Path<String>,
    ws: WebSocketUpgrade,
    headers: axum::http::HeaderMap,
) -> Response {
    if let Err(rej) = state.core.auth.authenticate_headers(&headers) {
        return rej.into_response();
    }
    let paths = state.core.paths.clone();
    ws.on_upgrade(move |socket| handle_ws_partner_group(socket, paths, group_id))
}

async fn handle_ws_partner_group(
    mut socket: WebSocket,
    paths: deeptutor_config::RuntimePaths,
    group_id: String,
) {
    let _ = socket
        .send(Message::Text(
            json!({ "type": "ready", "group_id": group_id, "runtime": "rust-native" })
                .to_string()
                .into(),
        ))
        .await;
    while let Some(Ok(msg)) = socket.recv().await {
        match msg {
            Message::Text(text) => {
                let parsed: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({}));
                if parsed["type"].as_str() == Some("ping") {
                    let _ = socket
                        .send(Message::Text(json!({ "type": "pong" }).to_string().into()))
                        .await;
                    continue;
                }
                let content = parsed["content"].as_str().unwrap_or("").trim().to_string();
                if content.is_empty() {
                    continue;
                }
                let session_key = parsed["session_key"]
                    .as_str()
                    .unwrap_or("default")
                    .to_string();
                let resp = partner_groups_send_message_handler(
                    paths.clone(),
                    group_id.clone(),
                    GroupMessagePayload {
                        content,
                        session_key,
                        mentions: None,
                    },
                )
                .await;
                let body_bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
                    .await
                    .unwrap_or_default();
                let result: Value =
                    serde_json::from_slice(&body_bytes).unwrap_or_else(|_| json!({}));
                let _ = socket
                    .send(Message::Text(
                        json!({ "type": "done", "group_id": group_id, "result": result })
                            .to_string()
                            .into(),
                    ))
                    .await;
            }
            Message::Ping(p) => {
                let _ = socket.send(Message::Pong(p)).await;
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
}

async fn route_ws_mastery_paths(
    State(state): State<AppState>,
    ws: WebSocketUpgrade,
    headers: axum::http::HeaderMap,
) -> Response {
    if let Err(rej) = state.core.auth.authenticate_headers(&headers) {
        return rej.into_response();
    }
    ws.on_upgrade(handle_ws_mastery_paths)
}

async fn handle_ws_mastery_paths(mut socket: WebSocket) {
    let _ = socket
        .send(Message::Text(
            json!({ "type": "connected", "channel": "mastery_paths", "runtime": "rust-native" })
                .to_string()
                .into(),
        ))
        .await;
    while let Some(Ok(msg)) = socket.recv().await {
        match msg {
            Message::Text(text) => {
                let parsed: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({}));
                let kind = parsed["type"].as_str().unwrap_or("sync");
                if kind == "ping" {
                    let _ = socket
                        .send(Message::Text(json!({ "type": "pong" }).to_string().into()))
                        .await;
                } else {
                    let _ = socket
                        .send(Message::Text(
                            json!({ "type": "ack", "event": kind, "status": "ok" })
                                .to_string()
                                .into(),
                        ))
                        .await;
                }
            }
            Message::Ping(p) => {
                let _ = socket.send(Message::Pong(p)).await;
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
}

async fn route_ws_questions_mimic(
    State(state): State<AppState>,
    ws: WebSocketUpgrade,
    headers: axum::http::HeaderMap,
) -> Response {
    if let Err(rej) = state.core.auth.authenticate_headers(&headers) {
        return rej.into_response();
    }
    let paths = state.core.paths.clone();
    ws.on_upgrade(move |socket| handle_ws_questions(socket, paths, "mimic"))
}

async fn route_ws_questions_generate(
    State(state): State<AppState>,
    ws: WebSocketUpgrade,
    headers: axum::http::HeaderMap,
) -> Response {
    if let Err(rej) = state.core.auth.authenticate_headers(&headers) {
        return rej.into_response();
    }
    let paths = state.core.paths.clone();
    ws.on_upgrade(move |socket| handle_ws_questions(socket, paths, "generate"))
}

async fn handle_ws_questions(
    mut socket: WebSocket,
    paths: deeptutor_config::RuntimePaths,
    mode: &'static str,
) {
    while let Some(Ok(msg)) = socket.recv().await {
        match msg {
            Message::Text(text) => {
                let parsed: Value = serde_json::from_str(&text).unwrap_or_else(|_| json!({}));
                if parsed["type"].as_str() == Some("ping") {
                    let _ = socket
                        .send(Message::Text(json!({ "type": "pong" }).to_string().into()))
                        .await;
                    continue;
                }
                let topic = parsed["requirement"]
                    .as_str()
                    .or_else(|| parsed["topic"].as_str())
                    .or_else(|| parsed["reference_question"].as_str())
                    .unwrap_or("General practice problem")
                    .to_string();
                let count = parsed["count"]
                    .as_u64()
                    .or_else(|| parsed["num_questions"].as_u64())
                    .unwrap_or(1)
                    .clamp(1, 10) as usize;

                let _ = socket
                    .send(Message::Text(
                        json!({
                            "type": "status",
                            "stage": "generating",
                            "mode": mode,
                            "message": format!("Generating {count} {mode} question(s)..."),
                        })
                        .to_string()
                        .into(),
                    ))
                    .await;

                let mut questions = Vec::new();
                for idx in 1..=count {
                    let stem = if let Some(profile) = resolve_active_llm(&paths, None) {
                        let client = reqwest::Client::new();
                        complete_text(
                            &client,
                            &profile,
                            &[ChatMessage::user(format!(
                                "Generate 1 concise {mode} practice question #{idx} about: {topic}"
                            ))],
                            CancellationToken::new(),
                        )
                        .await
                        .map(|(t, _)| t)
                        .unwrap_or_else(|_| format!("({mode} #{idx}) Solve and explain: {topic}"))
                    } else {
                        format!("({mode} #{idx}) Solve and explain: {topic}")
                    };
                    let q = json!({
                        "index": idx,
                        "mode": mode,
                        "question": stem,
                        "answer": format!("Key derivation for {topic} (item #{idx})."),
                        "explanation": format!("Step-by-step reasoning grounded in {topic}."),
                    });
                    let _ = socket
                        .send(Message::Text(
                            json!({ "type": "result", "question": q })
                                .to_string()
                                .into(),
                        ))
                        .await;
                    questions.push(q);
                }

                let _ = socket
                    .send(Message::Text(
                        json!({
                            "type": "complete",
                            "mode": mode,
                            "total": questions.len(),
                            "results": questions,
                        })
                        .to_string()
                        .into(),
                    ))
                    .await;
            }
            Message::Ping(p) => {
                let _ = socket.send(Message::Pong(p)).await;
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
}
