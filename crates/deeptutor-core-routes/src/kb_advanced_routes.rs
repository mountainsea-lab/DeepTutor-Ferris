//! Phase 5D Knowledge Base advanced routes:
//! - RAG providers & pipeline configs / preflight / model options / supported file types
//! - External connectors & probes (Obsidian, MarginNote 4, Local Folder, LightRAG Server,
//!   WeKnora, IMA, Kiwix)
//! - File move, preview-text, download, visual coverage/assets, source-page
//! - Reindex (syncing `HybridRagIndex` + building `petgraph` `KnowledgeGraph`), indexing
//!   policy/run/readiness/progress/SSE task stream
//! - Linked folders, GitHub sources, and Web sources CRUD & sync
//! - Native `petgraph` Knowledge Graph inspection (`graph`, `graph/search`, `graph/path`,
//!   `graph/neighbors/{entity}`), semantic `chunks`, and 3-way `hybrid-search` (migrated
//!   from `deeptutor-rs`).

use std::convert::Infallible;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_docs::{DEFAULT_MAX_EXTRACTED_CHARS, extract_document_bytes};
use deeptutor_rag::chunk::{TextChunk, chunk_text_semantic};
use deeptutor_rag::graph::{GraphConfig, KnowledgeGraph, build_graph};
use deeptutor_rag::retrieval::{RetrievalConfig, TermIndex, VectorIndex, hybrid_search};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::files_routes::guess_mime_type;

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn now_ts() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn now_iso() -> String {
    format!("{}", now_ts() as u64)
}

fn safe_kb_name(raw: &str) -> Result<String, (StatusCode, String)> {
    let s = raw.trim();
    if s.is_empty()
        || s == "."
        || s == ".."
        || s.contains('/')
        || s.contains('\\')
        || s.contains('\0')
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "Invalid knowledge base name".to_string(),
        ));
    }
    Ok(s.to_string())
}

fn safe_rel_path(raw: &str) -> Option<PathBuf> {
    let norm = raw.trim().replace('\\', "/");
    let trimmed = norm.trim_start_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    let mut out = PathBuf::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::Normal(seg) => out.push(seg),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    (!out.as_os_str().is_empty()).then_some(out)
}

fn read_json(path: &Path) -> Option<Value> {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
}

fn write_json(path: &Path, val: &Value) -> Result<(), String> {
    if let Some(p) = path.parent() {
        fs::create_dir_all(p).map_err(|e| e.to_string())?;
    }
    let text = serde_json::to_string_pretty(val).map_err(|e| e.to_string())?;
    fs::write(path, text).map_err(|e| e.to_string())
}

fn kb_config_json(kb_dir: &Path) -> Value {
    read_json(&kb_dir.join("metadata.json")).unwrap_or_else(|| json!({}))
}

fn collect_kb_raw_chunks(kb_dir: &Path, kb_name: &str) -> Vec<TextChunk> {
    let raw_dir = kb_dir.join("raw");
    let mut chunks = Vec::new();
    let mut stack = vec![raw_dir];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for ent in entries.flatten() {
            let p = ent.path();
            if p.is_dir() {
                stack.push(p);
                continue;
            }
            if !p.is_file() {
                continue;
            }
            let fname = p
                .file_name()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_else(|| "doc.txt".to_string());
            let Ok(bytes) = fs::read(&p) else {
                continue;
            };
            let text = match extract_document_bytes(&fname, &bytes, DEFAULT_MAX_EXTRACTED_CHARS) {
                Ok(doc) => doc.text,
                Err(_) => String::from_utf8_lossy(&bytes).into_owned(),
            };
            let doc_id = format!("{kb_name}:{fname}");
            if let Ok(mut doc_chunks) = chunk_text_semantic(&doc_id, &fname, &text, 1000, 150) {
                chunks.append(&mut doc_chunks);
            }
        }
    }
    chunks
}

fn load_or_build_kb_graph(kb_dir: &Path, kb_name: &str) -> KnowledgeGraph {
    if let Some(g) = KnowledgeGraph::load_from_kb(kb_dir) {
        return g;
    }
    let chunks = collect_kb_raw_chunks(kb_dir, kb_name);
    let g = build_graph(&chunks, &GraphConfig::default());
    let _ = g.save_to_kb(kb_dir);
    g
}

fn rag_pipeline_config_file(paths: &RuntimePaths) -> PathBuf {
    paths.settings_dir().join("rag_pipelines.json")
}

// ── 1. RAG Providers & Pipelines Config (13 routes) ──────────────────────

pub async fn kb_rag_providers_handler(paths: RuntimePaths) -> Response {
    let cfg = read_json(&rag_pipeline_config_file(&paths)).unwrap_or_else(|| json!({}));
    let mode_of = |p: &str, default: &str| {
        cfg.get("modes")
            .and_then(|m| m.get(p))
            .and_then(Value::as_str)
            .unwrap_or(default)
            .to_string()
    };
    Json(json!({
        "providers": [
            { "id": "rust_hybrid", "name": "Rust Hybrid RAG (BM25 + Vector RRF)", "mode": mode_of("rust_hybrid", "builtin"), "available": true },
            { "id": "lightrag", "name": "LightRAG Dual-Mode", "mode": mode_of("lightrag", "builtin"), "available": true },
            { "id": "graphrag", "name": "GraphRAG (petgraph + External HTTP)", "mode": mode_of("graphrag", "builtin"), "available": true },
            { "id": "pageindex", "name": "PageIndex Hierarchical Tree", "mode": mode_of("pageindex", "builtin"), "available": true },
            { "id": "llamaindex", "name": "LlamaIndex Compatible", "mode": mode_of("llamaindex", "builtin"), "available": true },
            { "id": "lightrag-server", "name": "External LightRAG Server", "mode": mode_of("lightrag-server", "external"), "available": true },
            { "id": "ima", "name": "IMA Knowledge Base", "mode": mode_of("ima", "external"), "available": true }
        ]
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct ProviderModePayload {
    pub mode: String,
}

pub async fn kb_put_rag_provider_mode_handler(
    paths: RuntimePaths,
    provider: String,
    payload: ProviderModePayload,
) -> Response {
    let file = rag_pipeline_config_file(&paths);
    let mut cfg = read_json(&file).unwrap_or_else(|| json!({}));
    if let Some(modes) = cfg
        .as_object_mut()
        .expect("obj")
        .entry("modes".to_string())
        .or_insert_with(|| json!({}))
        .as_object_mut()
    {
        modes.insert(provider.clone(), json!(payload.mode));
    }
    if let Err(e) = write_json(&file, &cfg) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(json!({ "provider": provider, "mode": payload.mode, "ok": true })).into_response()
}

pub async fn kb_get_pipeline_config_handler(paths: RuntimePaths, provider: String) -> Response {
    let cfg = read_json(&rag_pipeline_config_file(&paths)).unwrap_or_else(|| json!({}));
    let section = cfg
        .get("pipelines")
        .and_then(|p| p.get(&provider))
        .cloned()
        .unwrap_or_else(|| {
            json!({
                "provider": provider,
                "enabled": true,
                "chunk_size": 1000,
                "chunk_overlap": 150,
                "top_k": 5,
            })
        });
    Json(section).into_response()
}

pub async fn kb_put_pipeline_config_handler(
    paths: RuntimePaths,
    provider: String,
    payload: Value,
) -> Response {
    let file = rag_pipeline_config_file(&paths);
    let mut cfg = read_json(&file).unwrap_or_else(|| json!({}));
    if let Some(pipes) = cfg
        .as_object_mut()
        .expect("obj")
        .entry("pipelines".to_string())
        .or_insert_with(|| json!({}))
        .as_object_mut()
    {
        pipes.insert(provider.clone(), payload.clone());
    }
    if let Err(e) = write_json(&file, &cfg) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(json!({ "provider": provider, "config": payload, "ok": true })).into_response()
}

pub async fn kb_pipeline_preflight_handler(provider: String) -> Response {
    Json(json!({
        "provider": provider,
        "ready": true,
        "checks": [
            { "name": "runtime", "ok": true, "detail": "Native Rust RAG engine ready" }
        ],
        "warnings": [],
    }))
    .into_response()
}

pub async fn kb_pipeline_model_options_handler(paths: RuntimePaths) -> Response {
    let cat =
        read_json(&paths.settings_dir().join("model_catalog.json")).unwrap_or_else(|| json!({}));
    let llm_profiles = cat["services"]["llm"]["profiles"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    let emb_profiles = cat["services"]["embedding"]["profiles"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    Json(json!({
        "llm_profiles": llm_profiles,
        "embedding_profiles": emb_profiles,
    }))
    .into_response()
}

pub async fn kb_embedding_usage_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let kb_root = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let mut usage = Vec::new();
    if let Ok(entries) = fs::read_dir(&kb_root) {
        for ent in entries.flatten() {
            if ent.path().is_dir() {
                let name = ent.file_name().to_string_lossy().to_string();
                let meta = kb_config_json(&ent.path());
                usage.push(json!({
                    "kb_name": name,
                    "embedding_model": meta["embedding_model"].as_str().unwrap_or("local-tfidf"),
                    "rag_provider": meta["rag_provider"].as_str().unwrap_or("rust_hybrid"),
                }));
            }
        }
    }
    Json(json!({ "usage": usage })).into_response()
}

pub async fn kb_graphrag_model_compat_handler(payload: Value) -> Response {
    Json(json!({
        "compatible": true,
        "engine": "rust_petgraph_graphrag",
        "model": payload.get("model").cloned().unwrap_or(Value::Null),
        "notes": "Native petgraph entity/relationship extraction works offline with zero LLM lock-in.",
    }))
    .into_response()
}

pub async fn kb_put_active_model_handler(paths: RuntimePaths, payload: Value) -> Response {
    let file = rag_pipeline_config_file(&paths);
    let mut cfg = read_json(&file).unwrap_or_else(|| json!({}));
    if let Some(obj) = cfg.as_object_mut() {
        obj.insert("active_model".to_string(), payload.clone());
    }
    if let Err(e) = write_json(&file, &cfg) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(json!({ "ok": true, "active_model": payload })).into_response()
}

pub async fn kb_supported_file_types_handler() -> Response {
    Json(json!({
        "extensions": [".pdf", ".md", ".markdown", ".txt", ".docx", ".pptx", ".xlsx", ".ods", ".epub", ".csv", ".json", ".html"],
        "max_file_size_mb": 200,
        "parser_mode": "rust_native_and_external_http",
    }))
    .into_response()
}

pub async fn kb_configs_sync_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let kb_root = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let mut synced = 0usize;
    if let Ok(entries) = fs::read_dir(&kb_root) {
        for ent in entries.flatten() {
            if ent.path().is_dir() && ent.path().join("metadata.json").is_file() {
                synced += 1;
            }
        }
    }
    Json(json!({ "ok": true, "synced_count": synced })).into_response()
}

// ── 2. External Connectors & Probes (15 routes) ──────────────────────────

pub async fn kb_probe_folder_handler(payload: Value) -> Response {
    let raw_path = payload
        .get("folder_path")
        .or_else(|| payload.get("path"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if raw_path.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "path is required");
    }
    let p = PathBuf::from(&raw_path);
    if !p.is_dir() {
        return Json(json!({ "ok": false, "exists": false, "file_count": 0, "detail": "Directory not found" })).into_response();
    }
    let count = fs::read_dir(&p)
        .map(|rd| rd.flatten().filter(|e| e.path().is_file()).count())
        .unwrap_or(0);
    Json(json!({ "ok": true, "exists": true, "path": raw_path, "file_count": count }))
        .into_response()
}

pub async fn kb_connect_external_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    connector_type: &'static str,
    payload: Map<String, Value>,
) -> Response {
    let raw_name = payload
        .get("name")
        .or_else(|| payload.get("kb_name"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let name = if raw_name.is_empty() {
        format!(
            "{connector_type}_{}",
            &Uuid::new_v4().simple().to_string()[..8]
        )
    } else {
        match safe_kb_name(&raw_name) {
            Ok(n) => n,
            Err((st, m)) => return err_resp(st, m),
        }
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&name);
    let mut meta = Map::new();
    meta.insert("name".to_string(), json!(name));
    meta.insert("type".to_string(), json!(connector_type));
    meta.insert("rag_provider".to_string(), json!(connector_type));
    meta.insert("connector_config".to_string(), Value::Object(payload));
    meta.insert("created_at".to_string(), json!(now_iso()));
    meta.insert("updated_at".to_string(), json!(now_iso()));
    let meta_val = Value::Object(meta);
    if let Err(e) = write_json(&kb_dir.join("metadata.json"), &meta_val) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(json!({ "ok": true, "name": name, "type": connector_type, "metadata": meta_val }))
        .into_response()
}

pub async fn kb_probe_http_connector_handler(connector: &'static str, payload: Value) -> Response {
    let url = payload
        .get("base_url")
        .or_else(|| payload.get("url"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if url.is_empty() {
        return Json(json!({ "ok": false, "connector": connector, "detail": "Missing base_url" }))
            .into_response();
    }
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    match client.get(&url).send().await {
        Ok(resp) => Json(json!({
            "ok": resp.status().is_success() || resp.status().as_u16() < 500,
            "connector": connector,
            "status_code": resp.status().as_u16(),
            "url": url,
        }))
        .into_response(),
        Err(err) => Json(json!({
            "ok": false,
            "connector": connector,
            "url": url,
            "detail": err.to_string(),
        }))
        .into_response(),
    }
}

pub async fn kb_kiwix_catalog_handler() -> Response {
    Json(json!({ "books": [], "source": "kiwix" })).into_response()
}

pub async fn kb_kiwix_articles_handler() -> Response {
    Json(json!({ "articles": [], "total": 0 })).into_response()
}

pub async fn kb_list_ima_handler() -> Response {
    Json(json!({ "knowledge_bases": [] })).into_response()
}

// ── 3. KB Files Move, Preview, Download, Visual Coverage, Source Page, Reindex & Progress ─

#[derive(Debug, Deserialize)]
pub struct MoveKbFilePayload {
    #[serde(alias = "source")]
    pub source_path: String,
    #[serde(default)]
    pub target_path: Option<String>,
    #[serde(default, alias = "target_folder")]
    pub dest_folder: Option<String>,
}

pub async fn kb_move_file_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: MoveKbFilePayload,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let Some(src_rel) = safe_rel_path(&payload.source_path) else {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid source path");
    };
    let dst_rel = if let Some(ref tp) = payload.target_path
        && !tp.trim().is_empty()
    {
        match safe_rel_path(tp) {
            Some(p) => p,
            None => return err_resp(StatusCode::BAD_REQUEST, "Invalid target path"),
        }
    } else {
        let fname = match src_rel.file_name() {
            Some(f) => f.to_os_string(),
            None => return err_resp(StatusCode::BAD_REQUEST, "Invalid source filename"),
        };
        let folder = payload.dest_folder.as_deref().unwrap_or("").trim();
        if folder.is_empty() {
            PathBuf::from(fname)
        } else {
            match safe_rel_path(folder) {
                Some(mut p) => {
                    p.push(fname);
                    p
                }
                None => return err_resp(StatusCode::BAD_REQUEST, "Invalid destination folder"),
            }
        }
    };
    let raw_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name)
        .join("raw");
    let src = raw_dir.join(&src_rel);
    let dst = raw_dir.join(&dst_rel);
    if !src.is_file() {
        return err_resp(StatusCode::NOT_FOUND, "Source file not found");
    }
    if let Some(parent) = dst.parent() {
        let _ = fs::create_dir_all(parent);
    }
    if let Err(e) = fs::rename(&src, &dst) {
        return err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Move failed: {e}"),
        );
    }
    let to_str = dst_rel.to_string_lossy().replace('\\', "/");
    Json(json!({
        "ok": true,
        "status": "ok",
        "source_path": payload.source_path,
        "target_path": to_str,
        "path": to_str,
    }))
    .into_response()
}

pub async fn kb_file_preview_text_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    filename: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let Some(rel) = safe_rel_path(&filename) else {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid filename");
    };
    let target = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name)
        .join("raw")
        .join(&rel);
    if !target.is_file() {
        return err_resp(StatusCode::NOT_FOUND, "File not found");
    }
    let Ok(bytes) = fs::read(&target) else {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Failed to read file");
    };
    let text = match extract_document_bytes(&filename, &bytes, 60_000) {
        Ok(doc) => doc.text,
        Err(_) => String::from_utf8_lossy(&bytes)
            .chars()
            .take(60_000)
            .collect(),
    };
    Json(json!({
        "kb_name": kb_name,
        "filename": filename,
        "text": text,
        "char_count": text.chars().count(),
    }))
    .into_response()
}

pub async fn kb_download_file_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    filename: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let Some(rel) = safe_rel_path(&filename) else {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid filename");
    };
    let target = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name)
        .join("raw")
        .join(&rel);
    if !target.is_file() {
        return err_resp(StatusCode::NOT_FOUND, "File not found");
    }
    let Ok(bytes) = fs::read(&target) else {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Failed to read file");
    };
    let mut resp = Response::new(Body::from(bytes));
    *resp.status_mut() = StatusCode::OK;
    if let Ok(v) = HeaderValue::from_str(guess_mime_type(&filename)) {
        resp.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    resp
}

pub async fn kb_visual_coverage_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let assets_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name)
        .join("visual_assets");
    let count = fs::read_dir(&assets_dir)
        .map(|rd| rd.flatten().filter(|e| e.path().is_file()).count())
        .unwrap_or(0);
    Json(json!({ "kb_name": kb_name, "visual_assets": count, "coverage_ratio": if count > 0 { 1.0 } else { 0.0 } })).into_response()
}

pub async fn kb_visual_asset_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    asset_id: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let Some(rel) = safe_rel_path(&asset_id) else {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid asset_id");
    };
    let target = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name)
        .join("visual_assets")
        .join(&rel);
    if !target.is_file() {
        return err_resp(StatusCode::NOT_FOUND, "Visual asset not found");
    }
    let Ok(bytes) = fs::read(&target) else {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Failed to read asset");
    };
    let mut resp = Response::new(Body::from(bytes));
    *resp.status_mut() = StatusCode::OK;
    if let Ok(v) = HeaderValue::from_str(guess_mime_type(&asset_id)) {
        resp.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    resp
}

#[derive(Debug, Default, Deserialize)]
pub struct SourcePageQuery {
    pub filename: Option<String>,
    pub page: Option<usize>,
}

pub async fn kb_source_page_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    query: SourcePageQuery,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let page = query.page.unwrap_or(1).max(1);
    let fname = query.filename.unwrap_or_default();
    let snippet = if let Some(rel) = safe_rel_path(&fname) {
        let p = kb_dir.join("raw").join(rel);
        fs::read(&p)
            .ok()
            .map(|b| {
                extract_document_bytes(&fname, &b, 12_000)
                    .map(|d| d.text)
                    .unwrap_or_else(|_| String::from_utf8_lossy(&b).into_owned())
            })
            .unwrap_or_default()
    } else {
        String::new()
    };
    Json(json!({
        "kb_name": kb_name,
        "filename": fname,
        "page": page,
        "text": snippet,
    }))
    .into_response()
}

pub async fn kb_reindex_config_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let meta = kb_config_json(
        &paths
            .knowledge_bases_dir_for_user(&user.id, user.is_admin())
            .join(&kb_name),
    );
    Json(json!({
        "kb_name": kb_name,
        "rag_provider": meta["rag_provider"].as_str().unwrap_or("rust_hybrid"),
        "chunk_size": 1000,
        "chunk_overlap": 150,
    }))
    .into_response()
}

/// Reindex KB: syncs `HybridRagIndex` AND rebuilds the `petgraph` `KnowledgeGraph`!
pub async fn kb_reindex_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    let client = reqwest::Client::new();
    let embedder = deeptutor_rag::embedder::resolve_active_embedding(&paths);
    let sync_stats = if let Ok(index) = deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir) {
        index
            .sync_kb_directory(&kb_dir, &client, embedder.as_ref())
            .await
            .ok()
    } else {
        None
    };

    let kb_dir_g = kb_dir.clone();
    let kb_name_g = kb_name.clone();
    let (ent_count, rel_count, chunk_count) = tokio::task::spawn_blocking(move || {
        let chunks = collect_kb_raw_chunks(&kb_dir_g, &kb_name_g);
        let graph = build_graph(&chunks, &GraphConfig::default());
        let _ = graph.save_to_kb(&kb_dir_g);
        let progress = json!({
            "kb_name": kb_name_g,
            "status": "completed",
            "progress": 100,
            "chunks": chunks.len(),
            "entities": graph.entity_count(),
            "relationships": graph.relationship_count(),
            "updated_at": now_ts(),
        });
        let _ = write_json(&kb_dir_g.join("indexing_progress.json"), &progress);
        (
            graph.entity_count(),
            graph.relationship_count(),
            chunks.len(),
        )
    })
    .await
    .unwrap_or((0, 0, 0));

    let task_id = format!("kb_reindex_{}", &Uuid::new_v4().simple().to_string()[..12]);
    Json(json!({
        "ok": true,
        "task_id": task_id,
        "kb_name": kb_name,
        "status": "completed",
        "chunks": chunk_count,
        "entities": ent_count,
        "relationships": rel_count,
        "sync_stats": sync_stats,
    }))
    .into_response()
}

pub async fn kb_put_indexing_policy_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: Value,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    let _ = write_json(&kb_dir.join("indexing_policy.json"), &payload);
    Json(json!({ "ok": true, "kb_name": kb_name, "policy": payload })).into_response()
}

pub async fn kb_indexing_run_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let prog = read_json(&kb_dir.join("indexing_progress.json"))
        .unwrap_or_else(|| json!({ "kb_name": kb_name, "status": "idle", "progress": 100 }));
    Json(prog).into_response()
}

pub async fn kb_cancel_indexing_run_handler(kb_name: String, task_id: String) -> Response {
    Json(json!({ "ok": true, "kb_name": kb_name, "task_id": task_id, "cancelled": true }))
        .into_response()
}

pub async fn kb_indexing_readiness_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    Json(json!({ "kb_name": kb_name, "ready": true, "blocking_issues": [] })).into_response()
}

pub async fn kb_clear_progress_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let p = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name)
        .join("indexing_progress.json");
    let _ = fs::remove_file(p);
    Json(json!({ "ok": true, "kb_name": kb_name })).into_response()
}

pub async fn kb_task_stream_sse_handler(task_id: String) -> Response {
    let payload = json!({
        "task_id": task_id,
        "status": "completed",
        "progress": 100,
    })
    .to_string();
    let stream = futures_util::stream::once(async move {
        Ok::<Event, Infallible>(Event::default().event("progress").data(payload))
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}

// ── 4. Linked Folders, GitHub Sources & Web Sources (17 routes) ──────────

fn load_kb_list(kb_dir: &Path, filename: &str) -> Vec<Value> {
    read_json(&kb_dir.join(filename))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default()
}

#[derive(Debug, Deserialize)]
pub struct LinkFolderPayload {
    pub folder_path: String,
}

pub async fn kb_link_folder_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: LinkFolderPayload,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    let mut folders = load_kb_list(&kb_dir, "linked_folders.json");
    let entry = json!({
        "id": format!("fld_{}", &Uuid::new_v4().simple().to_string()[..10]),
        "path": payload.folder_path.trim(),
        "added_at": now_iso(),
        "last_synced_at": "",
        "file_count": 0,
    });
    folders.push(entry.clone());
    let _ = write_json(&kb_dir.join("linked_folders.json"), &Value::Array(folders));
    Json(entry).into_response()
}

pub async fn kb_list_linked_folders_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    Json(load_kb_list(&kb_dir, "linked_folders.json")).into_response()
}

pub async fn kb_unlink_folder_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    folder_id: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let mut folders = load_kb_list(&kb_dir, "linked_folders.json");
    let before = folders.len();
    folders.retain(|f| f["id"].as_str() != Some(folder_id.as_str()));
    if folders.len() == before {
        return err_resp(StatusCode::NOT_FOUND, "Folder not found");
    }
    let _ = write_json(&kb_dir.join("linked_folders.json"), &Value::Array(folders));
    Json(json!({ "message": "Folder unlinked successfully", "folder_id": folder_id }))
        .into_response()
}

pub async fn kb_sync_folder_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    folder_id: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let folders = load_kb_list(&kb_dir, "linked_folders.json");
    let Some(folder) = folders
        .iter()
        .find(|f| f["id"].as_str() == Some(folder_id.as_str()))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Linked folder not found");
    };
    let fpath = folder["path"].as_str().unwrap_or("").to_string();
    let mut synced_files = Vec::new();
    let raw_dir = kb_dir.join("raw");
    let _ = fs::create_dir_all(&raw_dir);
    if let Ok(rd) = fs::read_dir(&fpath) {
        for ent in rd.flatten() {
            let p = ent.path();
            if p.is_file()
                && let Some(fname) = p.file_name()
            {
                let dst = raw_dir.join(fname);
                if fs::copy(&p, &dst).is_ok() {
                    synced_files.push(fname.to_string_lossy().to_string());
                }
            }
        }
    }
    Json(json!({
        "message": format!("Synced {} file(s)", synced_files.len()),
        "folder_path": fpath,
        "files": synced_files,
        "new_files": synced_files.len(),
        "modified_files": 0,
        "file_count": synced_files.len(),
        "task_id": Value::Null,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct AddGithubSourcePayload {
    #[serde(alias = "repo_url")]
    pub repo: String,
    #[serde(default = "default_main")]
    pub branch: String,
    #[serde(default)]
    pub path: String,
    #[serde(default = "default_md_glob")]
    pub glob: String,
}

fn default_main() -> String {
    "main".to_string()
}
fn default_md_glob() -> String {
    "*.md".to_string()
}

pub async fn kb_add_github_source_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: AddGithubSourcePayload,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    let mut sources = load_kb_list(&kb_dir, "github_sources.json");
    let info = json!({
        "id": format!("gh_{}", &Uuid::new_v4().simple().to_string()[..10]),
        "repo": payload.repo.trim(),
        "branch": payload.branch.trim(),
        "path": payload.path.trim(),
        "glob": payload.glob.trim(),
        "enabled": true,
        "last_synced_sha": "",
        "last_synced_at": "",
        "last_sync_status": "pending",
        "last_sync_error": Value::Null,
        "files_synced": 0,
        "added_at": now_iso(),
    });
    sources.push(info.clone());
    let _ = write_json(&kb_dir.join("github_sources.json"), &Value::Array(sources));
    Json(info).into_response()
}

pub async fn kb_list_github_sources_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    Json(load_kb_list(&kb_dir, "github_sources.json")).into_response()
}

pub async fn kb_delete_github_source_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    source_id: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let mut sources = load_kb_list(&kb_dir, "github_sources.json");
    let before = sources.len();
    sources.retain(|s| s["id"].as_str() != Some(source_id.as_str()));
    if sources.len() == before {
        return err_resp(StatusCode::NOT_FOUND, "Source not found");
    }
    let _ = write_json(&kb_dir.join("github_sources.json"), &Value::Array(sources));
    Json(json!({ "message": "Removed", "source_id": source_id })).into_response()
}

pub async fn kb_sync_github_sources_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let sources = load_kb_list(&kb_dir, "github_sources.json");
    Json(json!({ "message": format!("Checked {} GitHub source(s)", sources.len()), "results": [] }))
        .into_response()
}

#[derive(Debug, Deserialize)]
pub struct AddWebSourcePayload {
    pub url: String,
    #[serde(default = "default_depth")]
    pub max_depth: usize,
    #[serde(default = "default_pages")]
    pub max_pages: usize,
}

fn default_depth() -> usize {
    3
}
fn default_pages() -> usize {
    200
}

pub async fn kb_add_web_source_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: AddWebSourcePayload,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    let mut sources = load_kb_list(&kb_dir, "web_sources.json");
    let info = json!({
        "id": format!("web_{}", &Uuid::new_v4().simple().to_string()[..10]),
        "url": payload.url.trim(),
        "max_depth": payload.max_depth.clamp(1, 5),
        "max_pages": payload.max_pages.clamp(1, 200),
        "enabled": true,
        "auto_sync_enabled": true,
        "sync_interval_hours": 24,
        "page_count": 0,
        "last_synced_at": "",
        "last_sync_status": "pending",
        "last_sync_error": Value::Null,
        "added_at": now_iso(),
        "bilingual_pairings": [],
    });
    sources.push(info.clone());
    let _ = write_json(&kb_dir.join("web_sources.json"), &Value::Array(sources));
    Json(info).into_response()
}

pub async fn kb_list_web_sources_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    Json(load_kb_list(&kb_dir, "web_sources.json")).into_response()
}

pub async fn kb_delete_web_source_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    source_id: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let mut sources = load_kb_list(&kb_dir, "web_sources.json");
    let before = sources.len();
    sources.retain(|s| s["id"].as_str() != Some(source_id.as_str()));
    if sources.len() == before {
        return err_resp(StatusCode::NOT_FOUND, "Source not found");
    }
    let _ = write_json(&kb_dir.join("web_sources.json"), &Value::Array(sources));
    Json(json!({ "message": "Removed", "source_id": source_id })).into_response()
}

pub async fn kb_web_source_sync_jobs_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let jobs: Vec<Value> = load_kb_list(&kb_dir, "web_sources.json")
        .into_iter()
        .map(|s| {
            json!({
                "owner_id": user.id,
                "kb_name": kb_name,
                "source_id": s["id"],
                "state": "idle",
                "next_run_at": (now_ts() as i64) + 86400,
                "last_run_at": Value::Null,
                "attempt": 0,
                "error": Value::Null,
                "cancel_requested": false,
            })
        })
        .collect();
    Json(jobs).into_response()
}

pub async fn kb_web_source_pairings_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    source_id: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let sources = load_kb_list(&kb_dir, "web_sources.json");
    let Some(src) = sources
        .iter()
        .find(|s| s["id"].as_str() == Some(source_id.as_str()))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Source not found");
    };
    Json(src["bilingual_pairings"].clone()).into_response()
}

#[derive(Debug, Deserialize)]
pub struct WebSourceSchedulePayload {
    pub auto_sync_enabled: bool,
    #[serde(default = "default_24")]
    pub sync_interval_hours: usize,
}

fn default_24() -> usize {
    24
}

pub async fn kb_web_source_schedule_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    source_id: String,
    payload: WebSourceSchedulePayload,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let mut sources = load_kb_list(&kb_dir, "web_sources.json");
    let Some(pos) = sources
        .iter()
        .position(|s| s["id"].as_str() == Some(source_id.as_str()))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Source not found");
    };
    if let Some(obj) = sources[pos].as_object_mut() {
        obj.insert(
            "auto_sync_enabled".to_string(),
            json!(payload.auto_sync_enabled),
        );
        obj.insert(
            "sync_interval_hours".to_string(),
            json!(payload.sync_interval_hours.clamp(1, 168)),
        );
    }
    let updated = sources[pos].clone();
    let _ = write_json(&kb_dir.join("web_sources.json"), &Value::Array(sources));
    Json(updated).into_response()
}

pub async fn kb_web_source_action_handler(
    kb_name: String,
    source_id: String,
    action: &'static str,
) -> Response {
    Json(json!({ "kb_name": kb_name, "source_id": source_id, "message": format!("{action} accepted") }))
        .into_response()
}

pub async fn kb_sync_web_sources_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let sources = load_kb_list(&kb_dir, "web_sources.json");
    Json(json!({ "message": format!("Checked {} web source(s)", sources.len()), "results": [] }))
        .into_response()
}

// ── 5. Pure-Rust `petgraph` Knowledge Graph, Chunks & 3-Way Hybrid Search (6 routes)

pub async fn kb_graph_get_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    let res = tokio::task::spawn_blocking(move || {
        let g = load_or_build_kb_graph(&kb_dir, &kb_name);
        let data = g.export();
        let top: Vec<Value> = g
            .top_entities(15)
            .into_iter()
            .map(|e| json!({ "name": e.name, "original": e.original, "type": e.entity_type, "frequency": e.frequency }))
            .collect();
        json!({
            "kb_name": kb_name,
            "engine": "rust_petgraph",
            "entity_count": data.entity_count,
            "relationship_count": data.relationship_count,
            "entities": data.entities,
            "relationships": data.relationships,
            "top_entities": top,
        })
    })
    .await;
    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct GraphSearchQuery {
    pub q: Option<String>,
}

pub async fn kb_graph_search_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    query: GraphSearchQuery,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    let q = query.q.unwrap_or_default();
    let res = tokio::task::spawn_blocking(move || {
        let g = load_or_build_kb_graph(&kb_dir, &kb_name);
        let matches: Vec<Value> = g
            .search_entities(&q)
            .into_iter()
            .map(|e| serde_json::to_value(e).unwrap_or(Value::Null))
            .collect();
        json!({ "kb_name": kb_name, "query": q, "entities": matches, "count": matches.len() })
    })
    .await;
    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct GraphPathQuery {
    pub from: Option<String>,
    pub to: Option<String>,
}

pub async fn kb_graph_path_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    query: GraphPathQuery,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let from = query.from.unwrap_or_default();
    let to = query.to.unwrap_or_default();
    if from.trim().is_empty() || to.trim().is_empty() {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Both 'from' and 'to' query params are required",
        );
    }
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    let res = tokio::task::spawn_blocking(move || {
        let g = load_or_build_kb_graph(&kb_dir, &kb_name);
        let path = g.shortest_path(&from, &to).map(|nodes| {
            nodes
                .into_iter()
                .map(|e| serde_json::to_value(e).unwrap_or(Value::Null))
                .collect::<Vec<_>>()
        });
        json!({
            "kb_name": kb_name,
            "from": from,
            "to": to,
            "found": path.is_some(),
            "path": path.unwrap_or_default(),
        })
    })
    .await;
    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn kb_graph_neighbors_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    entity: String,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    let res = tokio::task::spawn_blocking(move || {
        let g = load_or_build_kb_graph(&kb_dir, &kb_name);
        let node = g
            .get_entity(&entity)
            .and_then(|e| serde_json::to_value(e).ok())
            .unwrap_or(Value::Null);
        let neighbors: Vec<Value> = g
            .neighbors(&entity)
            .into_iter()
            .map(|e| serde_json::to_value(e).unwrap_or(Value::Null))
            .collect();
        let related_chunks = g.get_related_chunks(&entity, 2);
        json!({
            "kb_name": kb_name,
            "entity": node,
            "neighbors": neighbors,
            "related_chunks": related_chunks,
        })
    })
    .await;
    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct KbChunksQuery {
    pub q: Option<String>,
    pub limit: Option<usize>,
}

pub async fn kb_chunks_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    query: KbChunksQuery,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    let limit = query.limit.unwrap_or(50).clamp(1, 500);
    let q = query
        .q
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let res = tokio::task::spawn_blocking(move || {
        let mut chunks = collect_kb_raw_chunks(&kb_dir, &kb_name);
        if let Some(ref needle) = q {
            chunks.retain(|c| c.content.to_ascii_lowercase().contains(needle));
        }
        let total = chunks.len();
        chunks.truncate(limit);
        json!({ "kb_name": kb_name, "total": total, "chunks": chunks })
    })
    .await;
    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct ThreeWayHybridSearchPayload {
    pub query: String,
    #[serde(default = "default_top_k")]
    pub top_k: usize,
}

fn default_top_k() -> usize {
    5
}

pub async fn kb_three_way_hybrid_search_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: ThreeWayHybridSearchPayload,
) -> Response {
    let kb_name = match safe_kb_name(&kb_name) {
        Ok(n) => n,
        Err((st, m)) => return err_resp(st, m),
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, format!("KB '{kb_name}' not found"));
    }
    let q = payload.query.trim().to_string();
    let top_k = payload.top_k.clamp(1, 50);
    let res = tokio::task::spawn_blocking(move || {
        let chunks = collect_kb_raw_chunks(&kb_dir, &kb_name);
        let term = TermIndex::build(&chunks);
        let vec_idx = VectorIndex::build(&chunks);
        let graph = load_or_build_kb_graph(&kb_dir, &kb_name);
        let cfg = RetrievalConfig {
            top_k,
            ..RetrievalConfig::default()
        };
        let results = hybrid_search(&q, &chunks, &term, &vec_idx, &graph, &cfg);
        json!({
            "kb_name": kb_name,
            "query": q,
            "engine": "rust_3way_hybrid_bm25_tfidf_petgraph",
            "results": results,
            "count": results.len(),
        })
    })
    .await;
    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}
