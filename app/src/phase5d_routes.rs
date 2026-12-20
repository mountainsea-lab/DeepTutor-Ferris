//! Phase 5D native Rust route wiring merged into `native_routes::router()`:
//! - Knowledge Base advanced routes (64 HTTP routes + `WS /ws/knowledge-bases/{kb_name}/progress`):
//!   - RAG providers & pipeline configs / preflight / model options / embedding usage / supported types
//!   - External connectors & probes (Obsidian, MarginNote 4, Local Folder, LightRAG Server, WeKnora, IMA, Kiwix)
//!   - File download (`GET /files/{*filename}`), move (`POST /files/move`), preview-text, visual coverage/assets, source-page
//!   - Reindex (`HybridRagIndex` + `petgraph` `KnowledgeGraph`), retry, indexing policy/run/readiness/progress/SSE stream
//!   - Linked folders, GitHub sources, and Web sources CRUD & sync
//!   - Pure-Rust `petgraph` Knowledge Graph inspection (`graph`, `graph/search`, `graph/path`, `graph/neighbors/{entity}`),
//!     semantic `chunks`, and 3-way `hybrid-search` (migrated from `deeptutor-rs`)
//! - Co-Writer remaining routes (21 HTTP routes under `/api/documents/*`)
//! - Memory v3 Consolidator & Snapshot remaining routes (17 HTTP routes under `/api/memory/*`)
//! - Plugins Lifecycle & Frontend Pages (10 new HTTP routes under `/api/plugins/*`)
//! - Skills Hub (3 HTTP routes under `/api/skills/{hub/catalog,hub/detail,install}`)
//! - Space MCP (8 HTTP routes under `/api/space/mcp/*`)
//! - Space CLI Apps (5 HTTP routes under `/api/space/cli-apps/*`)

use std::collections::HashMap;

use axum::Router;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequest, Multipart, Path, Query, Request, State};
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{delete, get, post, put};
use deeptutor_core_routes::business_tail_routes::plugins_dispatch_route_handler;
use deeptutor_core_routes::cowriter_memory_adv_routes::{
    AnchorThreadPayload, AppendClipPayload, CoWriterAutoMarkPayload, CoWriterEditPayload,
    CoWriterReactEditPayload, CoWriterReviewPayload, CreateSuggestionPayload, LegacyRunModePayload,
    ListRunsQuery, MemoryApplyOpsPayload, MemoryRunStartPayload, ReviewSuggestionPayload,
    RunEventsQuery, SnapshotChangesQuery, cowriter_action_automark_handler,
    cowriter_action_edit_handler, cowriter_action_edit_react_handler,
    cowriter_action_edit_react_stream_handler, cowriter_anchor_thread_handler,
    cowriter_append_clip_handler, cowriter_backlinks_handler, cowriter_create_suggestion_handler,
    cowriter_delete_thread_handler, cowriter_due_review_cards_handler,
    cowriter_export_all_flashcards_handler, cowriter_export_doc_flashcards_handler,
    cowriter_get_asset_handler, cowriter_get_history_op_handler, cowriter_get_tool_call_handler,
    cowriter_grade_card_handler, cowriter_list_history_handler, cowriter_list_suggestions_handler,
    cowriter_list_threads_handler, cowriter_review_suggestion_handler,
    cowriter_upload_asset_handler, memory_apply_ops_handler, memory_cancel_run_handler,
    memory_clear_snapshot_changes_handler, memory_doc_lines_handler, memory_get_run_handler,
    memory_get_settings_handler, memory_get_snapshot_changes_handler, memory_get_snapshot_handler,
    memory_legacy_mode_stream_handler, memory_list_runs_handler, memory_put_settings_handler,
    memory_refresh_snapshot_handler, memory_start_run_handler, memory_stream_run_events_handler,
    memory_undo_run_handler,
};
use deeptutor_core_routes::kb_advanced_routes::{
    AddGithubSourcePayload, AddWebSourcePayload, GraphPathQuery, GraphSearchQuery,
    ImportGithubBatchPayload, KbChunksQuery, LinkFolderPayload, MoveKbFilePayload,
    PreviewGithubSourcePayload, ProviderModePayload, SourcePageQuery, SyncGithubSourcesPayload,
    ThreeWayHybridSearchPayload, VisualCoverageQuery, WebSourceSchedulePayload,
    kb_add_github_source_handler, kb_add_web_source_handler, kb_cancel_indexing_run_handler,
    kb_chunks_handler, kb_clear_progress_handler, kb_configs_sync_handler,
    kb_connect_external_handler, kb_delete_github_source_handler, kb_delete_web_source_handler,
    kb_download_file_handler, kb_embedding_usage_handler, kb_file_preview_text_handler,
    kb_get_pipeline_config_handler, kb_graph_get_handler, kb_graph_neighbors_handler,
    kb_graph_path_handler, kb_graph_search_handler, kb_graphrag_model_compat_handler,
    kb_import_github_batch_handler, kb_indexing_readiness_handler, kb_indexing_run_handler,
    kb_kiwix_articles_handler, kb_kiwix_catalog_handler, kb_link_folder_handler,
    kb_list_github_sources_handler, kb_list_ima_handler, kb_list_linked_folders_handler,
    kb_list_web_sources_handler, kb_move_file_handler, kb_pipeline_model_options_handler,
    kb_pipeline_preflight_handler, kb_preview_github_source_handler, kb_probe_folder_handler,
    kb_probe_http_connector_handler, kb_put_active_model_handler, kb_put_indexing_policy_handler,
    kb_put_pipeline_config_handler, kb_put_rag_provider_mode_handler, kb_rag_providers_handler,
    kb_reindex_config_handler, kb_reindex_handler, kb_source_page_handler,
    kb_supported_file_types_handler, kb_sync_folder_handler, kb_sync_github_sources_handler,
    kb_sync_web_sources_handler, kb_task_stream_sse_handler, kb_three_way_hybrid_search_handler,
    kb_unlink_folder_handler, kb_visual_asset_handler, kb_visual_coverage_handler,
    kb_web_source_action_handler, kb_web_source_pairings_handler, kb_web_source_schedule_handler,
    kb_web_source_sync_jobs_handler,
};
use deeptutor_core_routes::kb_routes::list_kbs_handler;
use deeptutor_core_routes::plugins_space_routes::{
    CliCatalogQuery, CliEnabledPayload, InstallSkillPayload, McpOAuthCallbackQuery,
    PluginApprovePayload, PluginInstallPayload, SkillsHubCatalogQuery, SkillsHubDetailQuery,
    SpaceMcpCatalogQuery, SpaceMcpInstallPayload, SpaceMcpServerPayload, plugins_approve_handler,
    plugins_get_page_asset_handler, plugins_get_page_handler, plugins_info_handler,
    plugins_install_handler, plugins_redirect_page_handler, plugins_rollback_handler,
    plugins_set_enabled_handler, plugins_uninstall_handler, skills_hub_catalog_handler,
    skills_hub_detail_handler, skills_install_handler, space_cli_catalog_handler,
    space_cli_install_handler, space_cli_list_apps_handler, space_cli_set_enabled_handler,
    space_cli_uninstall_handler, space_mcp_authorize_handler, space_mcp_catalog_handler,
    space_mcp_delete_server_handler, space_mcp_install_catalog_handler,
    space_mcp_list_servers_handler, space_mcp_oauth_callback_handler,
    space_mcp_test_server_handler, space_mcp_upsert_server_handler,
};
use deeptutor_core_routes::workspace_system_routes::settings_llm_options_handler;
use serde_json::{Map, Value, json};

use crate::native_routes::{
    AppState, parse_json_body, parse_optional_json_body, proxy_unported_method,
    unit_killed_to_original,
};
use crate::original;

pub fn active_routes() -> Vec<&'static str> {
    let mut routes = Vec::new();
    if !unit_killed_to_original("KB") {
        routes.extend([
            "GET /api/knowledge-bases/list",
            "GET /api/knowledge-bases/rag-providers",
            "PUT /api/knowledge-bases/rag-providers/{provider}/mode",
            "GET /api/knowledge-bases/rag-pipelines/{provider}/config",
            "PUT /api/knowledge-bases/rag-pipelines/{provider}/config",
            "GET /api/knowledge-bases/rag-pipelines/lightrag/model-options",
            "GET /api/knowledge-bases/rag-pipelines/{provider}/preflight",
            "GET /api/knowledge-bases/rag-pipelines/model-options",
            "GET /api/knowledge-bases/embedding-usage",
            "POST /api/knowledge-bases/rag-pipelines/graphrag/model-compatibility",
            "PUT /api/knowledge-bases/rag-pipelines/active-model",
            "GET /api/knowledge-bases/supported-file-types",
            "POST /api/knowledge-bases/configs/sync",
            "POST /api/knowledge-bases/connect-obsidian",
            "POST /api/knowledge-bases/connect-marginnote4",
            "POST /api/knowledge-bases/probe-folder",
            "POST /api/knowledge-bases/connect-folder",
            "POST /api/knowledge-bases/probe-lightrag-server",
            "POST /api/knowledge-bases/connect-lightrag-server",
            "POST /api/knowledge-bases/probe-edgequake",
            "POST /api/knowledge-bases/connect-edgequake",
            "POST /api/knowledge-bases/probe-weknora",
            "POST /api/knowledge-bases/connect-weknora",
            "POST /api/knowledge-bases/list-ima",
            "GET /api/knowledge-bases/kiwix-catalog",
            "POST /api/knowledge-bases/probe-kiwix",
            "POST /api/knowledge-bases/connect-kiwix",
            "GET /api/knowledge-bases/kiwix-articles",
            "POST /api/knowledge-bases/probe-ima",
            "POST /api/knowledge-bases/connect-ima",
            "GET /api/knowledge-bases/{kb_name}/ima-files",
            "POST /api/knowledge-bases/{kb_name}/files/move",
            "GET /api/knowledge-bases/{kb_name}/file-preview-text/{*filename}",
            "GET /api/knowledge-bases/{kb_name}/files/{*filename}",
            "GET /api/knowledge-bases/{kb_name}/visual-assets/{asset_id}",
            "GET /api/knowledge-bases/{kb_name}/visual-coverage",
            "GET /api/knowledge-bases/{kb_name}/source-page",
            "GET /api/knowledge-bases/tasks/{task_id}/stream",
            "GET /api/knowledge-bases/{kb_name}/reindex-config",
            "POST /api/knowledge-bases/{kb_name}/reindex",
            "PUT /api/knowledge-bases/{kb_name}/indexing-policy",
            "POST /api/knowledge-bases/{kb_name}/retry",
            "GET /api/knowledge-bases/{kb_name}/indexing-run",
            "POST /api/knowledge-bases/{kb_name}/indexing-run/{task_id}/cancel",
            "GET /api/knowledge-bases/{kb_name}/indexing-readiness",
            "GET /api/knowledge-bases/{kb_name}/progress",
            "POST /api/knowledge-bases/{kb_name}/progress/clear",
            "POST /api/knowledge-bases/{kb_name}/link-folder",
            "GET /api/knowledge-bases/{kb_name}/linked-folders",
            "DELETE /api/knowledge-bases/{kb_name}/linked-folders/{folder_id}",
            "POST /api/knowledge-bases/{kb_name}/sync-folder/{folder_id}",
            "POST /api/knowledge-bases/{kb_name}/github-source",
            "POST /api/knowledge-bases/{kb_name}/github-source/preview",
            "GET /api/knowledge-bases/{kb_name}/github-sources",
            "DELETE /api/knowledge-bases/{kb_name}/github-source/{source_id}",
            "POST /api/knowledge-bases/{kb_name}/github-source/{source_id}/import-batch",
            "POST /api/knowledge-bases/{kb_name}/sync-github",
            "POST /api/knowledge-bases/{kb_name}/web-source",
            "GET /api/knowledge-bases/{kb_name}/web-sources",
            "DELETE /api/knowledge-bases/{kb_name}/web-source/{source_id}",
            "GET /api/knowledge-bases/{kb_name}/web-source-sync",
            "GET /api/knowledge-bases/{kb_name}/web-source/{source_id}/pairings",
            "PUT /api/knowledge-bases/{kb_name}/web-source/{source_id}/schedule",
            "POST /api/knowledge-bases/{kb_name}/web-source/{source_id}/cancel",
            "POST /api/knowledge-bases/{kb_name}/web-source/{source_id}/retry",
            "POST /api/knowledge-bases/{kb_name}/sync-web",
            "GET /api/knowledge-bases/{kb_name}/graph",
            "GET /api/knowledge-bases/{kb_name}/graph/search",
            "GET /api/knowledge-bases/{kb_name}/graph/path",
            "GET /api/knowledge-bases/{kb_name}/graph/neighbors/{entity}",
            "GET /api/knowledge-bases/{kb_name}/chunks",
            "POST /api/knowledge-bases/{kb_name}/hybrid-search",
            "WS /ws/knowledge-bases/{kb_name}/progress",
        ]);
    }
    if !unit_killed_to_original("CO_WRITER") {
        routes.extend([
            "POST /api/documents/actions/edit",
            "POST /api/documents/actions/edit-react",
            "POST /api/documents/actions/edit-react/stream",
            "POST /api/documents/actions/automark",
            "GET /api/documents/history",
            "GET /api/documents/history/{operation_id}",
            "GET /api/documents/tool-calls/{operation_id}",
            "GET /api/documents/flashcards/export",
            "GET /api/documents/review/due",
            "GET /api/documents/{doc_id}/suggestions",
            "POST /api/documents/{doc_id}/suggestions",
            "POST /api/documents/{doc_id}/suggestions/{suggestion_id}",
            "GET /api/documents/{doc_id}/backlinks",
            "POST /api/documents/{doc_id}/assets",
            "GET /api/documents/{doc_id}/assets/{name}",
            "POST /api/documents/{doc_id}/clips",
            "GET /api/documents/{doc_id}/flashcards/export",
            "POST /api/documents/{doc_id}/review",
            "GET /api/documents/{doc_id}/threads",
            "POST /api/documents/{doc_id}/threads",
            "DELETE /api/documents/{doc_id}/threads/{session_id}",
        ]);
    }
    if !unit_killed_to_original("MEMORY") {
        routes.extend([
            "POST /api/memory/runs/start",
            "GET /api/memory/runs",
            "GET /api/memory/runs/{run_id}",
            "POST /api/memory/runs/{run_id}/cancel",
            "POST /api/memory/runs/{run_id}/undo",
            "GET /api/memory/runs/{run_id}/events",
            "POST /api/memory/doc/{layer}/{key}/update",
            "POST /api/memory/doc/{layer}/{key}/audit",
            "POST /api/memory/doc/{layer}/{key}/dedup",
            "GET /api/memory/doc/{layer}/{key}/lines",
            "POST /api/memory/doc/{layer}/{key}/apply",
            "GET /api/memory/settings",
            "PUT /api/memory/settings",
            "GET /api/memory/snapshot/{surface}",
            "POST /api/memory/snapshot/{surface}/refresh",
            "GET /api/memory/snapshot/{surface}/changes",
            "DELETE /api/memory/snapshot/{surface}/changes",
        ]);
    }
    if !unit_killed_to_original("WORKBENCH") {
        routes.extend([
            "GET /api/plugins/{plugin_id}/info",
            "POST /api/plugins/{plugin_id}/approve",
            "POST /api/plugins/{plugin_id}/enable",
            "POST /api/plugins/{plugin_id}/disable",
            "POST /api/plugins/{plugin_id}/install",
            "POST /api/plugins/{plugin_id}/rollback",
            "DELETE /api/plugins/{plugin_id}/installation",
            "GET /api/plugins/{plugin_id}/pages/{extension_id}",
            "GET /api/plugins/{plugin_id}/pages/{extension_id}/",
            "GET /api/plugins/{plugin_id}/pages/{extension_id}/assets/{*asset_path}",
            "GET /api/plugins/{plugin_id}/{*plugin_path}",
            "POST /api/plugins/{plugin_id}/{*plugin_path}",
            "PUT /api/plugins/{plugin_id}/{*plugin_path}",
            "PATCH /api/plugins/{plugin_id}/{*plugin_path}",
            "DELETE /api/plugins/{plugin_id}/{*plugin_path}",
            "GET /api/skills/hub/catalog",
            "GET /api/skills/hub/detail",
            "POST /api/skills/install",
        ]);
    }
    if !unit_killed_to_original("SPACE_MCP") {
        routes.extend([
            "GET /api/space/mcp/servers",
            "PUT /api/space/mcp/servers/{name}",
            "DELETE /api/space/mcp/servers/{name}",
            "POST /api/space/mcp/servers/{name}/authorize",
            "GET /api/space/mcp/oauth/callback",
            "POST /api/space/mcp/servers/{name}/test",
            "GET /api/space/mcp/catalog",
            "POST /api/space/mcp/catalog/{entry_id}/install",
        ]);
    }
    if !unit_killed_to_original("SPACE_CLI_APPS") {
        routes.extend([
            "GET /api/space/cli-apps/apps",
            "PUT /api/space/cli-apps/apps/{app_id}/enabled",
            "GET /api/space/cli-apps/catalog",
            "POST /api/space/cli-apps/catalog/{app_id}/install",
            "DELETE /api/space/cli-apps/apps/{app_id}",
        ]);
    }
    routes
}

pub fn router() -> Router<AppState> {
    Router::new()
        // ── Knowledge Base Advanced & `petgraph` Graph/Retrieval ─────────
        .route(
            "/api/knowledge-bases/list",
            get(route_kb_list_alias).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/rag-providers",
            get(route_kb_rag_providers).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/rag-providers/{provider}/mode",
            put(route_kb_put_provider_mode).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/rag-pipelines/{provider}/config",
            get(route_kb_get_pipeline_config)
                .put(route_kb_put_pipeline_config)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/rag-pipelines/lightrag/model-options",
            get(route_kb_lightrag_model_options).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/rag-pipelines/{provider}/preflight",
            get(route_kb_pipeline_preflight).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/rag-pipelines/model-options",
            get(route_kb_pipeline_model_options).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/embedding-usage",
            get(route_kb_embedding_usage).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/rag-pipelines/graphrag/model-compatibility",
            post(route_kb_graphrag_model_compat).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/rag-pipelines/active-model",
            put(route_kb_put_active_model).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/supported-file-types",
            get(route_kb_supported_file_types).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/configs/sync",
            post(route_kb_configs_sync).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/connect-obsidian",
            post(route_kb_connect_obsidian).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/connect-marginnote4",
            post(route_kb_connect_marginnote4).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/probe-folder",
            post(route_kb_probe_folder).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/connect-folder",
            post(route_kb_connect_folder).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/probe-lightrag-server",
            post(route_kb_probe_lightrag_server).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/connect-lightrag-server",
            post(route_kb_connect_lightrag_server).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/probe-edgequake",
            post(route_kb_probe_edgequake).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/connect-edgequake",
            post(route_kb_connect_edgequake).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/probe-weknora",
            post(route_kb_probe_weknora).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/connect-weknora",
            post(route_kb_connect_weknora).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/list-ima",
            post(route_kb_list_ima).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/kiwix-catalog",
            get(route_kb_kiwix_catalog).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/probe-kiwix",
            post(route_kb_probe_kiwix).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/connect-kiwix",
            post(route_kb_connect_kiwix).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/kiwix-articles",
            get(route_kb_kiwix_articles).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/probe-ima",
            post(route_kb_probe_ima).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/connect-ima",
            post(route_kb_connect_ima).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/ima-files",
            get(route_kb_ima_files).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/file-preview-text/{*filename}",
            get(route_kb_file_preview_text).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/visual-assets/{asset_id}",
            get(route_kb_visual_asset).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/visual-coverage",
            get(route_kb_visual_coverage).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/source-page",
            get(route_kb_source_page).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/tasks/{task_id}/stream",
            get(route_kb_task_stream).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/reindex-config",
            get(route_kb_reindex_config).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/reindex",
            post(route_kb_reindex).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/indexing-policy",
            put(route_kb_put_indexing_policy).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/retry",
            post(route_kb_reindex).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/indexing-run",
            get(route_kb_indexing_run).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/indexing-run/{task_id}/cancel",
            post(route_kb_cancel_indexing_run).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/indexing-readiness",
            get(route_kb_indexing_readiness).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/progress",
            get(route_kb_indexing_run).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/progress/clear",
            post(route_kb_clear_progress).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/link-folder",
            post(route_kb_link_folder).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/linked-folders",
            get(route_kb_list_linked_folders).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/linked-folders/{folder_id}",
            delete(route_kb_unlink_folder).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/sync-folder/{folder_id}",
            post(route_kb_sync_folder).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/github-source",
            post(route_kb_add_github_source).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/github-source/preview",
            post(route_kb_preview_github_source).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/github-sources",
            get(route_kb_list_github_sources).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/github-source/{source_id}",
            delete(route_kb_delete_github_source).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/github-source/{source_id}/import-batch",
            post(route_kb_import_github_batch).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/sync-github",
            post(route_kb_sync_github_sources).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/web-source",
            post(route_kb_add_web_source).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/web-sources",
            get(route_kb_list_web_sources).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/web-source/{source_id}",
            delete(route_kb_delete_web_source).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/web-source-sync",
            get(route_kb_web_source_sync_jobs).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/web-source/{source_id}/pairings",
            get(route_kb_web_source_pairings).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/web-source/{source_id}/schedule",
            put(route_kb_web_source_schedule).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/web-source/{source_id}/cancel",
            post(route_kb_web_source_cancel).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/web-source/{source_id}/retry",
            post(route_kb_web_source_retry).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/sync-web",
            post(route_kb_sync_web_sources).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/graph",
            get(route_kb_graph_get).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/graph/search",
            get(route_kb_graph_search).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/graph/path",
            get(route_kb_graph_path).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/graph/neighbors/{entity}",
            get(route_kb_graph_neighbors).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/chunks",
            get(route_kb_chunks).fallback(proxy_unported_method),
        )
        .route(
            "/api/knowledge-bases/{kb_name}/hybrid-search",
            post(route_kb_three_way_hybrid_search).fallback(proxy_unported_method),
        )
        .route(
            "/ws/knowledge-bases/{kb_name}/progress",
            get(route_ws_kb_progress),
        )
        // ── Co-Writer AI Actions, History, Suggestions, Backlinks, Assets, Clips, Review, Threads
        .route(
            "/api/documents/actions/edit",
            post(route_cw_action_edit).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/actions/edit-react",
            post(route_cw_action_edit_react).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/actions/edit-react/stream",
            post(route_cw_action_edit_react_stream).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/actions/automark",
            post(route_cw_action_automark).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/history",
            get(route_cw_list_history).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/history/{operation_id}",
            get(route_cw_get_history_op).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/tool-calls/{operation_id}",
            get(route_cw_get_tool_call).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/flashcards/export",
            get(route_cw_export_all_flashcards).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/review/due",
            get(route_cw_due_review_cards).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/{doc_id}/suggestions",
            get(route_cw_list_suggestions)
                .post(route_cw_create_suggestion)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/{doc_id}/suggestions/{suggestion_id}",
            post(route_cw_review_suggestion).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/{doc_id}/backlinks",
            get(route_cw_backlinks).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/{doc_id}/assets",
            post(route_cw_upload_asset).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/{doc_id}/assets/{name}",
            get(route_cw_get_asset).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/{doc_id}/clips",
            post(route_cw_append_clip).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/{doc_id}/flashcards/export",
            get(route_cw_export_doc_flashcards).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/{doc_id}/review",
            post(route_cw_grade_card).fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/{doc_id}/threads",
            get(route_cw_list_threads)
                .post(route_cw_anchor_thread)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/documents/{doc_id}/threads/{session_id}",
            delete(route_cw_delete_thread).fallback(proxy_unported_method),
        )
        // ── Memory v3 Consolidator, Lines, Apply, Settings & Snapshots ───
        .route(
            "/api/memory/runs/start",
            post(route_memory_start_run).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/runs",
            get(route_memory_list_runs).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/runs/{run_id}",
            get(route_memory_get_run).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/runs/{run_id}/cancel",
            post(route_memory_cancel_run).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/runs/{run_id}/undo",
            post(route_memory_undo_run).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/runs/{run_id}/events",
            get(route_memory_stream_run_events).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/doc/{layer}/{key}/update",
            post(route_memory_legacy_update).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/doc/{layer}/{key}/audit",
            post(route_memory_legacy_audit).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/doc/{layer}/{key}/dedup",
            post(route_memory_legacy_dedup).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/doc/{layer}/{key}/lines",
            get(route_memory_doc_lines).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/doc/{layer}/{key}/apply",
            post(route_memory_apply_ops).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/settings",
            get(route_memory_get_settings)
                .put(route_memory_put_settings)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/snapshot/{surface}",
            get(route_memory_get_snapshot).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/snapshot/{surface}/refresh",
            post(route_memory_refresh_snapshot).fallback(proxy_unported_method),
        )
        .route(
            "/api/memory/snapshot/{surface}/changes",
            get(route_memory_get_snapshot_changes)
                .delete(route_memory_clear_snapshot_changes)
                .fallback(proxy_unported_method),
        )
        // ── Plugins Lifecycle, Sandboxed Pages & Managed HTTP Route Dispatch ──
        // Unified under a single `{*rest}` catch-all to avoid Axum 0.8 (`matchit`)
        // conflict between literal siblings (`info`, `enable`, `pages/...`) and `{*plugin_path}`.
        .route(
            "/api/plugins/{plugin_id}/{*rest}",
            get(route_plugins_unified_dispatch)
                .post(route_plugins_unified_dispatch)
                .put(route_plugins_unified_dispatch)
                .patch(route_plugins_unified_dispatch)
                .delete(route_plugins_unified_dispatch)
                .fallback(proxy_unported_method),
        )
        // ── Skills Hub ───────────────────────────────────────────────────
        .route(
            "/api/skills/hub/catalog",
            get(route_skills_hub_catalog).fallback(proxy_unported_method),
        )
        .route(
            "/api/skills/hub/detail",
            get(route_skills_hub_detail).fallback(proxy_unported_method),
        )
        .route(
            "/api/skills/install",
            post(route_skills_install).fallback(proxy_unported_method),
        )
        // ── Space MCP ────────────────────────────────────────────────────
        .route(
            "/api/space/mcp/servers",
            get(route_space_mcp_list_servers).fallback(proxy_unported_method),
        )
        .route(
            "/api/space/mcp/servers/{name}",
            put(route_space_mcp_upsert_server)
                .delete(route_space_mcp_delete_server)
                .fallback(proxy_unported_method),
        )
        .route(
            "/api/space/mcp/servers/{name}/authorize",
            post(route_space_mcp_authorize).fallback(proxy_unported_method),
        )
        .route(
            "/api/space/mcp/oauth/callback",
            get(route_space_mcp_oauth_callback).fallback(proxy_unported_method),
        )
        .route(
            "/api/space/mcp/servers/{name}/test",
            post(route_space_mcp_test_server).fallback(proxy_unported_method),
        )
        .route(
            "/api/space/mcp/catalog",
            get(route_space_mcp_catalog).fallback(proxy_unported_method),
        )
        .route(
            "/api/space/mcp/catalog/{entry_id}/install",
            post(route_space_mcp_install_catalog).fallback(proxy_unported_method),
        )
        // ── Space CLI Apps ───────────────────────────────────────────────
        .route(
            "/api/space/cli-apps/apps",
            get(route_space_cli_list_apps).fallback(proxy_unported_method),
        )
        .route(
            "/api/space/cli-apps/apps/{app_id}/enabled",
            put(route_space_cli_set_enabled).fallback(proxy_unported_method),
        )
        .route(
            "/api/space/cli-apps/catalog",
            get(route_space_cli_catalog).fallback(proxy_unported_method),
        )
        .route(
            "/api/space/cli-apps/catalog/{app_id}/install",
            post(route_space_cli_install).fallback(proxy_unported_method),
        )
        .route(
            "/api/space/cli-apps/apps/{app_id}",
            delete(route_space_cli_uninstall).fallback(proxy_unported_method),
        )
}

fn require_admin_user(
    state: &AppState,
    headers: &axum::http::HeaderMap,
) -> Result<deeptutor_auth::CurrentUser, Response> {
    let user = state
        .core
        .auth
        .authenticate_headers(headers)
        .map_err(IntoResponse::into_response)?;
    if !user.is_admin() {
        return Err((
            StatusCode::FORBIDDEN,
            Json(json!({ "detail": "Admin privileges required" })),
        )
            .into_response());
    }
    Ok(user)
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

// ── Shared KB /files/{*filename} dispatchers attached directly in native_routes.rs ──

pub async fn route_kb_download_file(
    State(state): State<AppState>,
    Path((kb_name, filename)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_download_file_handler(state.core.paths.clone(), user, kb_name, filename).await
}

pub async fn route_kb_files_post_dispatch(
    State(state): State<AppState>,
    Path((kb_name, filename)): Path<(String, String)>,
    req: Request,
) -> Response {
    if filename != "move" {
        return proxy_unported_method(State(state), req).await;
    }
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: MoveKbFilePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_move_file_handler(state.core.paths.clone(), user, kb_name, payload).await
}

// ── Knowledge Base Advanced Route Wrappers ───────────────────────────────

async fn route_kb_list_alias(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    list_kbs_handler(state.core.paths.clone(), user).await
}

async fn route_kb_rag_providers(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    kb_rag_providers_handler(state.core.paths.clone()).await
}

async fn route_kb_put_provider_mode(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_admin_user(&state, req.headers()) {
        return r;
    }
    let payload: ProviderModePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_put_rag_provider_mode_handler(state.core.paths.clone(), provider, payload).await
}

async fn route_kb_get_pipeline_config(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    kb_get_pipeline_config_handler(state.core.paths.clone(), provider).await
}

async fn route_kb_put_pipeline_config(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_admin_user(&state, req.headers()) {
        return r;
    }
    let payload: Value = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_put_pipeline_config_handler(state.core.paths.clone(), provider, payload).await
}

async fn route_kb_pipeline_preflight(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    kb_pipeline_preflight_handler(state.core.paths.clone(), provider).await
}

async fn route_kb_lightrag_model_options(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    settings_llm_options_handler(state.core.paths.clone()).await
}

async fn route_kb_pipeline_model_options(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    kb_pipeline_model_options_handler(state.core.paths.clone()).await
}

async fn route_kb_embedding_usage(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_embedding_usage_handler(state.core.paths.clone(), user).await
}

async fn route_kb_graphrag_model_compat(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let payload: Value = parse_json_body(req).await.unwrap_or_else(|_| json!({}));
    kb_graphrag_model_compat_handler(payload).await
}

async fn route_kb_put_active_model(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_admin_user(&state, req.headers()) {
        return r;
    }
    let payload: Value = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_put_active_model_handler(state.core.paths.clone(), payload).await
}

async fn route_kb_supported_file_types(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    kb_supported_file_types_handler().await
}

async fn route_kb_configs_sync(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_configs_sync_handler(state.core.paths.clone(), user).await
}

async fn route_kb_connect_obsidian(State(state): State<AppState>, req: Request) -> Response {
    route_kb_connect_impl(state, req, "obsidian", false).await
}

async fn route_kb_connect_marginnote4(State(state): State<AppState>, req: Request) -> Response {
    route_kb_connect_impl(state, req, "marginnote4", false).await
}

async fn route_kb_connect_folder(State(state): State<AppState>, req: Request) -> Response {
    route_kb_connect_impl(state, req, "folder", false).await
}

async fn route_kb_connect_lightrag_server(State(state): State<AppState>, req: Request) -> Response {
    route_kb_connect_impl(state, req, "lightrag_server", false).await
}

async fn route_kb_connect_edgequake(State(state): State<AppState>, req: Request) -> Response {
    route_kb_connect_impl(state, req, "edgequake", false).await
}

async fn route_kb_connect_weknora(State(state): State<AppState>, req: Request) -> Response {
    route_kb_connect_impl(state, req, "weknora", true).await
}

async fn route_kb_connect_kiwix(State(state): State<AppState>, req: Request) -> Response {
    route_kb_connect_impl(state, req, "kiwix", true).await
}

async fn route_kb_connect_ima(State(state): State<AppState>, req: Request) -> Response {
    route_kb_connect_impl(state, req, "ima", false).await
}

async fn route_kb_connect_impl(
    state: AppState,
    req: Request,
    connector_type: &'static str,
    admin_only: bool,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = if admin_only {
        match require_admin_user(&state, req.headers()) {
            Ok(u) => u,
            Err(r) => return r,
        }
    } else {
        match require_user(&state, req.headers()) {
            Ok(u) => u,
            Err(r) => return r,
        }
    };
    let payload: Map<String, Value> = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_connect_external_handler(state.core.paths.clone(), user, connector_type, payload).await
}

async fn route_kb_probe_folder(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let payload: Value = parse_json_body(req).await.unwrap_or_else(|_| json!({}));
    kb_probe_folder_handler(payload).await
}

async fn route_kb_probe_lightrag_server(State(state): State<AppState>, req: Request) -> Response {
    route_kb_probe_http_impl(state, req, "lightrag_server", false).await
}

async fn route_kb_probe_edgequake(State(state): State<AppState>, req: Request) -> Response {
    route_kb_probe_http_impl(state, req, "edgequake", false).await
}

async fn route_kb_probe_weknora(State(state): State<AppState>, req: Request) -> Response {
    route_kb_probe_http_impl(state, req, "weknora", true).await
}

async fn route_kb_probe_kiwix(State(state): State<AppState>, req: Request) -> Response {
    route_kb_probe_http_impl(state, req, "kiwix", true).await
}

async fn route_kb_probe_ima(State(state): State<AppState>, req: Request) -> Response {
    route_kb_probe_http_impl(state, req, "ima", false).await
}

async fn route_kb_probe_http_impl(
    state: AppState,
    req: Request,
    connector: &'static str,
    admin_only: bool,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let auth_res = if admin_only {
        require_admin_user(&state, req.headers())
    } else {
        require_user(&state, req.headers())
    };
    if let Err(r) = auth_res {
        return r;
    }
    let payload: Value = parse_json_body(req).await.unwrap_or_else(|_| json!({}));
    kb_probe_http_connector_handler(connector, payload).await
}

async fn route_kb_list_ima(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    kb_list_ima_handler().await
}

async fn route_kb_ima_files(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    Json(json!({ "kb_name": kb_name, "files": [] })).into_response()
}

async fn route_kb_kiwix_catalog(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_admin_user(&state, req.headers()) {
        return r;
    }
    kb_kiwix_catalog_handler().await
}

async fn route_kb_kiwix_articles(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    kb_kiwix_articles_handler().await
}

async fn route_kb_file_preview_text(
    State(state): State<AppState>,
    Path((kb_name, filename)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_file_preview_text_handler(state.core.paths.clone(), user, kb_name, filename).await
}

async fn route_kb_visual_asset(
    State(state): State<AppState>,
    Path((kb_name, asset_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_visual_asset_handler(state.core.paths.clone(), user, kb_name, asset_id).await
}

async fn route_kb_visual_coverage(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    Query(query): Query<VisualCoverageQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_visual_coverage_handler(state.core.paths.clone(), user, kb_name, query).await
}

async fn route_kb_source_page(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    Query(query): Query<SourcePageQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_source_page_handler(state.core.paths.clone(), user, kb_name, query).await
}

async fn route_kb_task_stream(
    State(state): State<AppState>,
    Path(task_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_task_stream_sse_handler(state.core.paths.clone(), user, task_id).await
}

async fn route_kb_reindex_config(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_reindex_config_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_reindex(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_reindex_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_put_indexing_policy(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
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
    kb_put_indexing_policy_handler(state.core.paths.clone(), user, kb_name, payload).await
}

async fn route_kb_indexing_run(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_indexing_run_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_cancel_indexing_run(
    State(state): State<AppState>,
    Path((kb_name, task_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    kb_cancel_indexing_run_handler(kb_name, task_id).await
}

async fn route_kb_indexing_readiness(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_indexing_readiness_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_clear_progress(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_clear_progress_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_link_folder(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: LinkFolderPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_link_folder_handler(state.core.paths.clone(), user, kb_name, payload).await
}

async fn route_kb_list_linked_folders(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_list_linked_folders_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_unlink_folder(
    State(state): State<AppState>,
    Path((kb_name, folder_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_unlink_folder_handler(state.core.paths.clone(), user, kb_name, folder_id).await
}

async fn route_kb_sync_folder(
    State(state): State<AppState>,
    Path((kb_name, folder_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_sync_folder_handler(state.core.paths.clone(), user, kb_name, folder_id).await
}

async fn route_kb_add_github_source(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: AddGithubSourcePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_add_github_source_handler(state.core.paths.clone(), user, kb_name, payload).await
}

async fn route_kb_list_github_sources(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_list_github_sources_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_delete_github_source(
    State(state): State<AppState>,
    Path((kb_name, source_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_delete_github_source_handler(state.core.paths.clone(), user, kb_name, source_id).await
}

async fn route_kb_preview_github_source(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: PreviewGithubSourcePayload = match parse_optional_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_preview_github_source_handler(state.core.paths.clone(), user, kb_name, payload).await
}

async fn route_kb_import_github_batch(
    State(state): State<AppState>,
    Path((kb_name, source_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: ImportGithubBatchPayload = match parse_optional_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_import_github_batch_handler(state.core.paths.clone(), user, kb_name, source_id, payload)
        .await
}

async fn route_kb_sync_github_sources(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: SyncGithubSourcesPayload = match parse_optional_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_sync_github_sources_handler(state.core.paths.clone(), user, kb_name, payload).await
}

async fn route_kb_add_web_source(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: AddWebSourcePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_add_web_source_handler(state.core.paths.clone(), user, kb_name, payload).await
}

async fn route_kb_list_web_sources(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_list_web_sources_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_delete_web_source(
    State(state): State<AppState>,
    Path((kb_name, source_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_delete_web_source_handler(state.core.paths.clone(), user, kb_name, source_id).await
}

async fn route_kb_web_source_sync_jobs(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_web_source_sync_jobs_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_web_source_pairings(
    State(state): State<AppState>,
    Path((kb_name, source_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_web_source_pairings_handler(state.core.paths.clone(), user, kb_name, source_id).await
}

async fn route_kb_web_source_schedule(
    State(state): State<AppState>,
    Path((kb_name, source_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: WebSourceSchedulePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_web_source_schedule_handler(state.core.paths.clone(), user, kb_name, source_id, payload)
        .await
}

async fn route_kb_web_source_cancel(
    State(state): State<AppState>,
    Path((kb_name, source_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    kb_web_source_action_handler(kb_name, source_id, "cancel").await
}

async fn route_kb_web_source_retry(
    State(state): State<AppState>,
    Path((kb_name, source_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    kb_web_source_action_handler(kb_name, source_id, "retry").await
}

async fn route_kb_sync_web_sources(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_sync_web_sources_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_graph_get(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_graph_get_handler(state.core.paths.clone(), user, kb_name).await
}

async fn route_kb_graph_search(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    Query(query): Query<GraphSearchQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_graph_search_handler(state.core.paths.clone(), user, kb_name, query).await
}

async fn route_kb_graph_path(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    Query(query): Query<GraphPathQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_graph_path_handler(state.core.paths.clone(), user, kb_name, query).await
}

async fn route_kb_graph_neighbors(
    State(state): State<AppState>,
    Path((kb_name, entity)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_graph_neighbors_handler(state.core.paths.clone(), user, kb_name, entity).await
}

async fn route_kb_chunks(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    Query(query): Query<KbChunksQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    kb_chunks_handler(state.core.paths.clone(), user, kb_name, query).await
}

async fn route_kb_three_way_hybrid_search(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("KB") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: ThreeWayHybridSearchPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    kb_three_way_hybrid_search_handler(state.core.paths.clone(), user, kb_name, payload).await
}

async fn route_ws_kb_progress(
    State(state): State<AppState>,
    Path(kb_name): Path<String>,
    ws: WebSocketUpgrade,
    headers: axum::http::HeaderMap,
) -> Response {
    let user = match state.core.auth.authenticate_headers(&headers) {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };
    let paths = state.core.paths.clone();
    ws.on_upgrade(move |socket| handle_kb_progress_ws(socket, paths, user, kb_name))
}

async fn handle_kb_progress_ws(
    mut socket: WebSocket,
    paths: deeptutor_config::RuntimePaths,
    user: deeptutor_auth::CurrentUser,
    kb_name: String,
) {
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let progress = std::fs::read_to_string(kb_dir.join("indexing_progress.json"))
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .unwrap_or_else(|| json!({ "kb_name": kb_name, "status": "idle", "progress": 100 }));
    let _ = socket
        .send(Message::Text(progress.to_string().into()))
        .await;
    while let Some(Ok(msg)) = socket.recv().await {
        match msg {
            Message::Ping(p) => {
                let _ = socket.send(Message::Pong(p)).await;
            }
            Message::Text(t) if t.as_str().contains("ping") => {
                let _ = socket
                    .send(Message::Text(json!({ "type": "pong" }).to_string().into()))
                    .await;
            }
            Message::Close(_) => break,
            _ => {}
        }
    }
}

// ── Co-Writer Advanced Route Wrappers ────────────────────────────────────

async fn route_cw_action_edit(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CoWriterEditPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    cowriter_action_edit_handler(state.core.paths.clone(), user, payload).await
}

async fn route_cw_action_edit_react(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CoWriterReactEditPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    cowriter_action_edit_react_handler(state.core.paths.clone(), user, payload).await
}

async fn route_cw_action_edit_react_stream(
    State(state): State<AppState>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CoWriterReactEditPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    cowriter_action_edit_react_stream_handler(state.core.paths.clone(), user, payload).await
}

async fn route_cw_action_automark(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CoWriterAutoMarkPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    cowriter_action_automark_handler(state.core.paths.clone(), user, payload).await
}

async fn route_cw_list_history(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    cowriter_list_history_handler(state.core.paths.clone(), user).await
}

async fn route_cw_get_history_op(
    State(state): State<AppState>,
    Path(operation_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    cowriter_get_history_op_handler(state.core.paths.clone(), user, operation_id).await
}

async fn route_cw_get_tool_call(
    State(state): State<AppState>,
    Path(operation_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    cowriter_get_tool_call_handler(state.core.paths.clone(), user, operation_id).await
}

async fn route_cw_export_all_flashcards(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    cowriter_export_all_flashcards_handler(state.core.paths.clone(), user).await
}

async fn route_cw_due_review_cards(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    cowriter_due_review_cards_handler(state.core.paths.clone(), user).await
}

async fn route_cw_list_suggestions(
    State(state): State<AppState>,
    Path(doc_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    cowriter_list_suggestions_handler(state.core.paths.clone(), user, doc_id).await
}

async fn route_cw_create_suggestion(
    State(state): State<AppState>,
    Path(doc_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CreateSuggestionPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    cowriter_create_suggestion_handler(state.core.paths.clone(), user, doc_id, payload).await
}

async fn route_cw_review_suggestion(
    State(state): State<AppState>,
    Path((doc_id, suggestion_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: ReviewSuggestionPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    cowriter_review_suggestion_handler(
        state.core.paths.clone(),
        user,
        doc_id,
        suggestion_id,
        payload,
    )
    .await
}

async fn route_cw_backlinks(
    State(state): State<AppState>,
    Path(doc_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    cowriter_backlinks_handler(state.core.paths.clone(), user, doc_id).await
}

async fn route_cw_upload_asset(
    State(state): State<AppState>,
    Path(doc_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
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
    cowriter_upload_asset_handler(state.core.paths.clone(), user, doc_id, multipart).await
}

async fn route_cw_get_asset(
    State(state): State<AppState>,
    Path((doc_id, name)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    cowriter_get_asset_handler(state.core.paths.clone(), user, doc_id, name).await
}

async fn route_cw_append_clip(
    State(state): State<AppState>,
    Path(doc_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: AppendClipPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    cowriter_append_clip_handler(state.core.paths.clone(), user, doc_id, payload).await
}

async fn route_cw_export_doc_flashcards(
    State(state): State<AppState>,
    Path(doc_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    cowriter_export_doc_flashcards_handler(state.core.paths.clone(), user, doc_id).await
}

async fn route_cw_grade_card(
    State(state): State<AppState>,
    Path(doc_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CoWriterReviewPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    cowriter_grade_card_handler(state.core.paths.clone(), user, doc_id, payload).await
}

async fn route_cw_list_threads(
    State(state): State<AppState>,
    Path(doc_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    cowriter_list_threads_handler(state.core.paths.clone(), user, doc_id).await
}

async fn route_cw_anchor_thread(
    State(state): State<AppState>,
    Path(doc_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: AnchorThreadPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    cowriter_anchor_thread_handler(state.core.paths.clone(), user, doc_id, payload).await
}

async fn route_cw_delete_thread(
    State(state): State<AppState>,
    Path((doc_id, session_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("CO_WRITER") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    cowriter_delete_thread_handler(state.core.paths.clone(), user, doc_id, session_id).await
}

// ── Memory Consolidator & Snapshot Route Wrappers ────────────────────────

async fn route_memory_start_run(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: MemoryRunStartPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    memory_start_run_handler(state.core.paths.clone(), user, payload).await
}

async fn route_memory_list_runs(
    State(state): State<AppState>,
    Query(query): Query<ListRunsQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    memory_list_runs_handler(state.core.paths.clone(), user, query).await
}

async fn route_memory_get_run(
    State(state): State<AppState>,
    Path(run_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    memory_get_run_handler(state.core.paths.clone(), user, run_id).await
}

async fn route_memory_cancel_run(
    State(state): State<AppState>,
    Path(run_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    memory_cancel_run_handler(state.core.paths.clone(), user, run_id).await
}

async fn route_memory_undo_run(
    State(state): State<AppState>,
    Path(run_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    memory_undo_run_handler(state.core.paths.clone(), user, run_id).await
}

async fn route_memory_stream_run_events(
    State(state): State<AppState>,
    Path(run_id): Path<String>,
    Query(query): Query<RunEventsQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    memory_stream_run_events_handler(state.core.paths.clone(), user, run_id, query).await
}

async fn route_memory_legacy_update(
    State(state): State<AppState>,
    Path((layer, key)): Path<(String, String)>,
    req: Request,
) -> Response {
    route_memory_legacy_impl(state, layer, key, "update", req).await
}

async fn route_memory_legacy_audit(
    State(state): State<AppState>,
    Path((layer, key)): Path<(String, String)>,
    req: Request,
) -> Response {
    route_memory_legacy_impl(state, layer, key, "audit", req).await
}

async fn route_memory_legacy_dedup(
    State(state): State<AppState>,
    Path((layer, key)): Path<(String, String)>,
    req: Request,
) -> Response {
    route_memory_legacy_impl(state, layer, key, "dedup", req).await
}

async fn route_memory_legacy_impl(
    state: AppState,
    layer: String,
    key: String,
    mode: &'static str,
    req: Request,
) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: Option<LegacyRunModePayload> = parse_json_body(req).await.ok();
    memory_legacy_mode_stream_handler(state.core.paths.clone(), user, layer, key, mode, payload)
        .await
}

async fn route_memory_doc_lines(
    State(state): State<AppState>,
    Path((layer, key)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    memory_doc_lines_handler(state.core.paths.clone(), user, layer, key).await
}

async fn route_memory_apply_ops(
    State(state): State<AppState>,
    Path((layer, key)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: MemoryApplyOpsPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    memory_apply_ops_handler(state.core.paths.clone(), user, layer, key, payload).await
}

async fn route_memory_get_settings(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    memory_get_settings_handler(state.core.paths.clone(), user).await
}

async fn route_memory_put_settings(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("MEMORY") {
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
    memory_put_settings_handler(state.core.paths.clone(), user, payload).await
}

async fn route_memory_get_snapshot(
    State(state): State<AppState>,
    Path(surface): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    memory_get_snapshot_handler(state.core.paths.clone(), user, surface).await
}

async fn route_memory_refresh_snapshot(
    State(state): State<AppState>,
    Path(surface): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    memory_refresh_snapshot_handler(state.core.paths.clone(), user, surface).await
}

async fn route_memory_get_snapshot_changes(
    State(state): State<AppState>,
    Path(surface): Path<String>,
    Query(query): Query<SnapshotChangesQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    memory_get_snapshot_changes_handler(state.core.paths.clone(), user, surface, query).await
}

async fn route_memory_clear_snapshot_changes(
    State(state): State<AppState>,
    Path(surface): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("MEMORY") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    memory_clear_snapshot_changes_handler(state.core.paths.clone(), user, surface).await
}

// ── Plugins, Skills Hub, Space MCP, Space CLI Apps Route Wrappers ────────

async fn route_plugins_unified_dispatch(
    State(state): State<AppState>,
    Path((plugin_id, rest)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    let method = req.method().clone();
    // 1. Known lifecycle endpoints
    match (method.clone(), rest.as_str()) {
        (Method::GET, "info") => {
            return route_plugins_info(State(state), Path(plugin_id), req).await;
        }
        (Method::POST, "approve") => {
            return route_plugins_approve(State(state), Path(plugin_id), req).await;
        }
        (Method::POST, "enable") => {
            return route_plugins_enable(State(state), Path(plugin_id), req).await;
        }
        (Method::POST, "disable") => {
            return route_plugins_disable(State(state), Path(plugin_id), req).await;
        }
        (Method::POST, "install") => {
            return route_plugins_install(State(state), Path(plugin_id), req).await;
        }
        (Method::POST, "rollback") => {
            return route_plugins_rollback(State(state), Path(plugin_id), req).await;
        }
        (Method::DELETE, "installation") => {
            return route_plugins_uninstall(State(state), Path(plugin_id), req).await;
        }
        _ => {}
    }

    // 2. Known sandboxed frontend page endpoints (`pages/{ext}`, `pages/{ext}/`, `pages/{ext}/assets/{*path}`)
    if method == Method::GET
        && let Some(after_pages) = rest.strip_prefix("pages/")
    {
        if let Some((ext_id, asset_path)) = after_pages.split_once("/assets/") {
            return route_plugins_get_page_asset(
                State(state),
                Path((plugin_id, ext_id.to_string(), asset_path.to_string())),
                req,
            )
            .await;
        }
        if let Some(ext_id) = after_pages.strip_suffix('/')
            && !ext_id.contains('/')
            && !ext_id.is_empty()
        {
            return route_plugins_get_page(
                State(state),
                Path((plugin_id, ext_id.to_string())),
                req,
            )
            .await;
        }
        if !after_pages.contains('/') && !after_pages.is_empty() {
            return route_plugins_redirect_page(
                State(state),
                Path((plugin_id, after_pages.to_string())),
                req,
            )
            .await;
        }
    }

    // 3. Managed plugin HTTP route dispatch (`GET/POST/PUT/PATCH/DELETE /{plugin_id}/{*plugin_path}`)
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    let query = Query::<HashMap<String, String>>::try_from_uri(req.uri())
        .map(|Query(q)| q)
        .unwrap_or_default();
    let raw_body = axum::body::to_bytes(req.into_body(), 2 * 1024 * 1024)
        .await
        .map(|b| b.to_vec())
        .unwrap_or_default();
    plugins_dispatch_route_handler(
        state.core.paths.clone(),
        method,
        plugin_id,
        rest,
        query,
        raw_body,
    )
    .await
}

async fn route_plugins_info(
    State(state): State<AppState>,
    Path(plugin_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    plugins_info_handler(state.core.paths.clone(), plugin_id).await
}

async fn route_plugins_approve(
    State(state): State<AppState>,
    Path(plugin_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_admin_user(&state, req.headers()) {
        return r;
    }
    let payload: PluginApprovePayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    plugins_approve_handler(state.core.paths.clone(), plugin_id, payload).await
}

async fn route_plugins_enable(
    State(state): State<AppState>,
    Path(plugin_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_admin_user(&state, req.headers()) {
        return r;
    }
    plugins_set_enabled_handler(state.core.paths.clone(), plugin_id, true).await
}

async fn route_plugins_disable(
    State(state): State<AppState>,
    Path(plugin_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_admin_user(&state, req.headers()) {
        return r;
    }
    plugins_set_enabled_handler(state.core.paths.clone(), plugin_id, false).await
}

async fn route_plugins_install(
    State(state): State<AppState>,
    Path(plugin_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_admin_user(&state, req.headers()) {
        return r;
    }
    let payload: PluginInstallPayload =
        parse_json_body(req).await.unwrap_or(PluginInstallPayload {
            version: "latest".to_string(),
            allow_deprecated: false,
        });
    plugins_install_handler(state.core.paths.clone(), plugin_id, payload).await
}

async fn route_plugins_rollback(
    State(state): State<AppState>,
    Path(plugin_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_admin_user(&state, req.headers()) {
        return r;
    }
    plugins_rollback_handler(state.core.paths.clone(), plugin_id).await
}

async fn route_plugins_uninstall(
    State(state): State<AppState>,
    Path(plugin_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_admin_user(&state, req.headers()) {
        return r;
    }
    plugins_uninstall_handler(state.core.paths.clone(), plugin_id).await
}

async fn route_plugins_redirect_page(
    State(state): State<AppState>,
    Path((plugin_id, extension_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    plugins_redirect_page_handler(state.core.paths.clone(), plugin_id, extension_id).await
}

async fn route_plugins_get_page(
    State(state): State<AppState>,
    Path((plugin_id, extension_id)): Path<(String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    plugins_get_page_handler(state.core.paths.clone(), plugin_id, extension_id).await
}

async fn route_plugins_get_page_asset(
    State(state): State<AppState>,
    Path((plugin_id, extension_id, asset_path)): Path<(String, String, String)>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    plugins_get_page_asset_handler(
        state.core.paths.clone(),
        plugin_id,
        extension_id,
        asset_path,
    )
    .await
}

async fn route_skills_hub_catalog(
    State(state): State<AppState>,
    Query(query): Query<SkillsHubCatalogQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    skills_hub_catalog_handler(query).await
}

async fn route_skills_hub_detail(
    State(state): State<AppState>,
    Query(query): Query<SkillsHubDetailQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    skills_hub_detail_handler(query).await
}

async fn route_skills_install(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("WORKBENCH") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: InstallSkillPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    skills_install_handler(state.core.paths.clone(), user, payload).await
}

async fn route_space_mcp_list_servers(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SPACE_MCP") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    space_mcp_list_servers_handler(state.core.paths.clone(), user).await
}

async fn route_space_mcp_upsert_server(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SPACE_MCP") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: SpaceMcpServerPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    space_mcp_upsert_server_handler(state.core.paths.clone(), user, name, payload).await
}

async fn route_space_mcp_delete_server(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SPACE_MCP") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    space_mcp_delete_server_handler(state.core.paths.clone(), user, name).await
}

async fn route_space_mcp_authorize(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SPACE_MCP") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let host = req
        .headers()
        .get("host")
        .and_then(|h| h.to_str().ok())
        .unwrap_or("127.0.0.1:8001");
    let proto = req
        .headers()
        .get("x-forwarded-proto")
        .and_then(|h| h.to_str().ok())
        .unwrap_or("http");
    let origin = format!("{proto}://{host}");
    space_mcp_authorize_handler(state.core.paths.clone(), user, name, origin).await
}

async fn route_space_mcp_oauth_callback(
    State(state): State<AppState>,
    Query(query): Query<McpOAuthCallbackQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SPACE_MCP") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    space_mcp_oauth_callback_handler(state.core.paths.clone(), user, query).await
}

async fn route_space_mcp_test_server(
    State(state): State<AppState>,
    Path(name): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SPACE_MCP") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: SpaceMcpServerPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    space_mcp_test_server_handler(state.core.paths.clone(), user, name, payload).await
}

async fn route_space_mcp_catalog(
    State(state): State<AppState>,
    Query(query): Query<SpaceMcpCatalogQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SPACE_MCP") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    space_mcp_catalog_handler(state.core.paths.clone(), user, query).await
}

async fn route_space_mcp_install_catalog(
    State(state): State<AppState>,
    Path(entry_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SPACE_MCP") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: SpaceMcpInstallPayload = parse_json_body(req).await.unwrap_or_default();
    space_mcp_install_catalog_handler(state.core.paths.clone(), user, entry_id, payload).await
}

async fn route_space_cli_list_apps(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("SPACE_CLI_APPS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    space_cli_list_apps_handler(state.core.paths.clone(), user).await
}

async fn route_space_cli_set_enabled(
    State(state): State<AppState>,
    Path(app_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SPACE_CLI_APPS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    let payload: CliEnabledPayload = match parse_json_body(req).await {
        Ok(p) => p,
        Err(r) => return r,
    };
    space_cli_set_enabled_handler(state.core.paths.clone(), user, app_id, payload).await
}

async fn route_space_cli_catalog(
    State(state): State<AppState>,
    Query(query): Query<CliCatalogQuery>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SPACE_CLI_APPS") {
        return original::proxy(State(state.original), req).await;
    }
    if let Err(r) = require_user(&state, req.headers()) {
        return r;
    }
    space_cli_catalog_handler(state.core.paths.clone(), query).await
}

async fn route_space_cli_install(
    State(state): State<AppState>,
    Path(app_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SPACE_CLI_APPS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_admin_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    space_cli_install_handler(state.core.paths.clone(), user, app_id).await
}

async fn route_space_cli_uninstall(
    State(state): State<AppState>,
    Path(app_id): Path<String>,
    req: Request,
) -> Response {
    if unit_killed_to_original("SPACE_CLI_APPS") {
        return original::proxy(State(state.original), req).await;
    }
    let user = match require_admin_user(&state, req.headers()) {
        Ok(u) => u,
        Err(r) => return r,
    };
    space_cli_uninstall_handler(state.core.paths.clone(), user, app_id).await
}
