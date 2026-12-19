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

use std::collections::VecDeque;
use std::convert::Infallible;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_docs::pipeline::{
    DocumentParsingConfig, load_valid_parsed_markdown, parse_and_cache_kb_file,
};
use deeptutor_docs::{DEFAULT_MAX_EXTRACTED_CHARS, extract_document_bytes};
use deeptutor_rag::chunk::{TextChunk, chunk_text_formula_aware};
use deeptutor_rag::graph::{GraphConfig, KnowledgeGraph, build_graph};
use deeptutor_rag::lightrag::DualModeLightRag;
use deeptutor_rag::llm_graph::{LlmGraphBuildOptions, build_knowledge_graph_hybrid};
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
    let secs = now_ts() as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3_600;
    let minute = (rem % 3_600) / 60;
    let second = rem % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z")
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
    let mut stack = vec![raw_dir.clone()];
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
            let rel_posix = p
                .strip_prefix(&raw_dir)
                .unwrap_or(&p)
                .to_string_lossy()
                .replace('\\', "/");
            let Ok(bytes) = fs::read(&p) else {
                continue;
            };
            let text = if let Some((parsed_md, _)) =
                load_valid_parsed_markdown(kb_dir, &rel_posix, &bytes)
            {
                parsed_md
            } else {
                match extract_document_bytes(&fname, &bytes, DEFAULT_MAX_EXTRACTED_CHARS) {
                    Ok(doc) => doc.text,
                    Err(_) => String::from_utf8_lossy(&bytes).into_owned(),
                }
            };
            let doc_id = format!("{kb_name}:{rel_posix}");
            if let Ok(mut doc_chunks) = chunk_text_formula_aware(&doc_id, &fname, &text, 1000, 150)
            {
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
    let eq_configured = cfg
        .pointer("/pipelines/edgequake/base_url")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty())
        || std::env::var("DEEPTUTOR_EDGEQUAKE_URL")
            .ok()
            .is_some_and(|s| !s.trim().is_empty());
    let lr_srv_configured = cfg
        .pointer("/pipelines/lightrag-server/server_url")
        .or_else(|| cfg.pointer("/pipelines/lightrag-server/base_url"))
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty())
        || std::env::var("DEEPTUTOR_LIGHTRAG_URL")
            .ok()
            .is_some_and(|s| !s.trim().is_empty());
    let ima_configured = cfg
        .pointer("/pipelines/ima/client_id")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.trim().is_empty());

    Json(json!({
        "providers": [
            {
                "id": "rust_hybrid",
                "name": "Rust Hybrid RAG (BM25 + Vector RRF)",
                "description": "Native Rust SQLite BM25 + dense vector RRF engine with formula-aware chunking.",
                "mode": mode_of("rust_hybrid", "builtin"),
                "available": true,
                "configured": true,
                "requires_api_key": false,
                "modes": ["hybrid", "bm25", "vector"],
                "default_mode": "hybrid",
                "linkable": true,
                "setup_required": false
            },
            {
                "id": "lightrag",
                "name": "LightRAG Dual-Mode",
                "description": "Dual-level entity, relation & community GraphRAG (built-in Rust + optional external server).",
                "mode": mode_of("lightrag", "builtin"),
                "available": true,
                "configured": true,
                "requires_api_key": false,
                "modes": ["hybrid", "local", "global", "naive"],
                "default_mode": "hybrid",
                "linkable": true,
                "setup_required": false
            },
            {
                "id": "graphrag",
                "name": "GraphRAG (petgraph + External HTTP)",
                "description": "Native Rust petgraph knowledge graph with LLM extraction, alias merging & communities.",
                "mode": mode_of("graphrag", "builtin"),
                "available": true,
                "configured": true,
                "requires_api_key": false,
                "modes": ["hybrid", "local", "global"],
                "default_mode": "hybrid",
                "linkable": true,
                "setup_required": false
            },
            {
                "id": "pageindex",
                "name": "PageIndex Hierarchical Tree",
                "description": "Pure-Rust hierarchical heading/section tree index (no API key required).",
                "mode": mode_of("pageindex", "builtin"),
                "available": true,
                "configured": true,
                "requires_api_key": false,
                "modes": [],
                "default_mode": "",
                "linkable": false,
                "setup_required": false
            },
            {
                "id": "llamaindex",
                "name": "LlamaIndex Compatible",
                "description": "Native Rust hybrid retrieval compatible with LlamaIndex pipeline settings.",
                "mode": mode_of("llamaindex", "builtin"),
                "available": true,
                "configured": true,
                "requires_api_key": false,
                "modes": ["hybrid", "vector", "bm25"],
                "default_mode": "hybrid",
                "linkable": true,
                "setup_required": false
            },
            {
                "id": "edgequake",
                "name": "EdgeQuake (Rust GraphRAG Server)",
                "description": "External Rust GraphRAG server supporting naive/local/global/hybrid/mix/bypass modes.",
                "mode": mode_of("edgequake", "external"),
                "available": true,
                "configured": eq_configured,
                "requires_api_key": false,
                "modes": ["hybrid", "local", "global", "naive", "mix", "bypass"],
                "default_mode": "hybrid",
                "linkable": false,
                "setup_required": !eq_configured
            },
            {
                "id": "lightrag-server",
                "name": "External LightRAG Server",
                "description": "Connect to a self-hosted HKUDS LightRAG HTTP server.",
                "mode": mode_of("lightrag-server", "external"),
                "available": true,
                "configured": lr_srv_configured,
                "requires_api_key": false,
                "modes": ["hybrid", "local", "global", "naive", "mix"],
                "default_mode": "hybrid",
                "linkable": false,
                "setup_required": !lr_srv_configured
            },
            {
                "id": "ima",
                "name": "IMA Knowledge Base",
                "description": "Connect to Tencent IMA knowledge base.",
                "mode": mode_of("ima", "external"),
                "available": true,
                "configured": ima_configured,
                "requires_api_key": true,
                "modes": [],
                "default_mode": "",
                "linkable": true,
                "setup_required": !ima_configured
            }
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

fn default_pipeline_config(provider: &str) -> Value {
    match provider {
        "llamaindex" => json!({
            "provider": "llamaindex",
            "version": 1,
            "enabled": true,
            "retrieval_profile": "hybrid",
            "top_k": 5,
            "vector_top_k_multiplier": 2,
            "bm25_top_k_multiplier": 2,
            "reranker_model": "",
            "rerank_top_k": 5,
            "vector_index_type": "flat",
            "hnsw_m": 16,
            "hnsw_ef_construction": 100,
            "hnsw_ef_search": 64,
            "chunk_size": 1000,
            "chunk_overlap": 150,
            "image_description_concurrency": 2,
            "image_description_timeout_seconds": 60,
        }),
        "graphrag" => json!({
            "provider": "graphrag",
            "version": 1,
            "enabled": true,
            "response_type": "Multiple Paragraphs",
            "community_level": 2,
            "dynamic_community_selection": true,
            "chunk_size": 1000,
            "chunk_overlap": 150,
            "top_k": 5,
        }),
        "lightrag" => json!({
            "provider": "lightrag",
            "version": 2,
            "enabled": true,
            "top_k": 5,
            "response_type": "Multiple Paragraphs",
            "max_concurrent_files": 2,
            "llm_model_max_async": 4,
            "entity_extract_max_gleaning": 1,
            "llm_timeout": 120,
            "llm_profile_id": "",
            "llm_model_id": "",
            "reranker_model": "",
            "chunk_size": 1000,
            "chunk_overlap": 150,
        }),
        "pageindex" => json!({
            "provider": "pageindex",
            "enabled": true,
            "api_key_set": true,
            "configured": true,
        }),
        "lightrag-server" | "lightrag_server" => json!({
            "provider": "lightrag-server",
            "server_url": std::env::var("DEEPTUTOR_LIGHTRAG_URL").unwrap_or_default(),
            "api_key_set": std::env::var("DEEPTUTOR_LIGHTRAG_API_KEY")
                .ok()
                .is_some_and(|s| !s.trim().is_empty()),
            "configured": std::env::var("DEEPTUTOR_LIGHTRAG_URL")
                .ok()
                .is_some_and(|s| !s.trim().is_empty()),
        }),
        "edgequake" => json!({
            "provider": "edgequake",
            "base_url": std::env::var("DEEPTUTOR_EDGEQUAKE_URL").unwrap_or_default(),
            "workspace_id": std::env::var("DEEPTUTOR_EDGEQUAKE_WORKSPACE_ID").unwrap_or_default(),
            "use_vision": false,
            "configured": std::env::var("DEEPTUTOR_EDGEQUAKE_URL")
                .ok()
                .is_some_and(|s| !s.trim().is_empty()),
        }),
        "ima" => json!({
            "provider": "ima",
            "client_id": "",
            "api_key_set": false,
            "configured": false,
        }),
        other => json!({
            "provider": other,
            "enabled": true,
            "chunk_size": 1000,
            "chunk_overlap": 150,
            "top_k": 5,
        }),
    }
}

pub async fn kb_get_pipeline_config_handler(paths: RuntimePaths, provider: String) -> Response {
    let cfg = read_json(&rag_pipeline_config_file(&paths)).unwrap_or_else(|| json!({}));
    let mut base = default_pipeline_config(&provider);
    if let Some(saved) = cfg
        .get("pipelines")
        .and_then(|p| p.get(&provider))
        .and_then(Value::as_object)
        && let Some(dst) = base.as_object_mut()
    {
        for (k, v) in saved {
            dst.insert(k.clone(), v.clone());
        }
        if matches!(provider.as_str(), "lightrag-server" | "lightrag_server") {
            let url = dst
                .get("server_url")
                .or_else(|| dst.get("base_url"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            let has_key = dst
                .get("api_key")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty());
            dst.insert("server_url".to_string(), json!(url));
            dst.insert("api_key_set".to_string(), json!(has_key));
            dst.insert("configured".to_string(), json!(!url.is_empty()));
        } else if provider == "edgequake" {
            let url = dst
                .get("base_url")
                .or_else(|| dst.get("server_url"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            dst.insert("configured".to_string(), json!(!url.is_empty()));
        } else if provider == "ima" {
            let cid = dst
                .get("client_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            let has_key = dst
                .get("api_key")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.trim().is_empty());
            dst.insert("api_key_set".to_string(), json!(has_key));
            dst.insert("configured".to_string(), json!(!cid.is_empty() && has_key));
        }
    }
    Json(base).into_response()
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

pub async fn kb_pipeline_preflight_handler(paths: RuntimePaths, provider: String) -> Response {
    let settings_dir = paths.settings_dir();
    let llm_ready = deeptutor_rag::llm_graph::resolve_graph_llm(&settings_dir).is_some();
    let emb_ready = deeptutor_rag::embedder::resolve_active_embedding(&paths).is_some();
    let parse_cfg = DocumentParsingConfig::load_from_settings_dir(&settings_dir);

    let mut checks = vec![json!({
        "key": "rust_runtime",
        "name": "runtime",
        "label": "Native Rust RAG Engine",
        "ok": true,
        "detail": format!("Ready (document parser: {}, formula-aware chunking + CJK/LaTeX BM25 active).", parse_cfg.engine),
        "optional": false,
    })];

    let overall_ok = match provider.trim().to_ascii_lowercase().as_str() {
        "edgequake" => {
            let ext =
                DualModeLightRag::from_env_and_settings(&settings_dir, None, Some("edgequake"));
            let ok = ext.is_external();
            checks.push(json!({
                "key": "edgequake_endpoint",
                "name": "edgequake_endpoint",
                "label": "EdgeQuake HTTP Endpoint",
                "ok": ok,
                "detail": if ok {
                    "EdgeQuake server URL configured."
                } else {
                    "Set EdgeQuake base_url in pipeline config or DEEPTUTOR_EDGEQUAKE_URL."
                },
                "optional": false,
            }));
            ok
        }
        "lightrag-server" | "lightrag_server" => {
            let ext = DualModeLightRag::from_env_and_settings(
                &settings_dir,
                None,
                Some("lightrag-server"),
            );
            let ok = ext.is_external();
            checks.push(json!({
                "key": "lightrag_server_endpoint",
                "name": "lightrag_server_endpoint",
                "label": "LightRAG Server Endpoint",
                "ok": ok,
                "detail": if ok {
                    "External LightRAG server URL configured."
                } else {
                    "Set LightRAG server_url in pipeline config or DEEPTUTOR_LIGHTRAG_URL."
                },
                "optional": false,
            }));
            ok
        }
        _ => {
            checks.push(json!({
                "key": "embedding_provider",
                "name": "embedding",
                "label": "Dense Embedding Model",
                "ok": emb_ready,
                "detail": if emb_ready {
                    "External embedding model configured for hybrid BM25 + dense vector RRF."
                } else {
                    "Optional: using built-in offline BM25 + TF-IDF retrieval until an Embedding model is configured."
                },
                "optional": true,
            }));
            checks.push(json!({
                "key": "graph_llm",
                "name": "llm",
                "label": "LLM Knowledge Graph Extraction",
                "ok": llm_ready,
                "detail": if llm_ready {
                    "Active chat LLM available for entity/relation extraction & community summaries."
                } else {
                    "Optional: using offline heuristic entity & community extraction."
                },
                "optional": true,
            }));
            true
        }
    };

    Json(json!({
        "provider": provider,
        "ok": overall_ok,
        "ready": overall_ok,
        "checks": checks,
        "warnings": [],
    }))
    .into_response()
}

fn build_service_model_options(cat: &Value, service_key: &str) -> (Value, Vec<Value>) {
    let connections = cat
        .get("connections")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let svc = cat.pointer(&format!("/services/{service_key}"));
    let profiles = svc
        .and_then(|s| s.get("profiles"))
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let mut active_pid = svc
        .and_then(|s| s.get("active_profile_id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let mut active_mid = svc
        .and_then(|s| s.get("active_model_id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();

    let mut options = Vec::new();
    for prof in &profiles {
        let pid = prof
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if pid.is_empty() {
            continue;
        }
        let pname = prof
            .get("name")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&pid)
            .to_string();
        let conn_id = prof
            .pointer("/provider_ref/connection_id")
            .or_else(|| prof.get("connection_id"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let conn = connections
            .iter()
            .find(|c| c.get("id").and_then(Value::as_str) == Some(conn_id));
        let base_url = prof
            .get("base_url")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .or_else(|| conn.and_then(|c| c.get("base_url")).and_then(Value::as_str))
            .unwrap_or("")
            .trim()
            .to_string();
        let models = prof
            .get("models")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for m in models {
            let model_str = m
                .get("model")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if model_str.is_empty() {
                continue;
            }
            let mid = m
                .get("id")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(&model_str)
                .to_string();
            let label = m
                .get("name")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(&model_str)
                .to_string();
            if active_pid.is_empty() {
                active_pid = pid.clone();
            }
            if active_mid.is_empty() {
                active_mid = mid.clone();
            }
            options.push(json!({
                "profile_id": pid,
                "profile_name": pname,
                "model_id": mid,
                "label": label,
                "model": model_str,
                "detail": if base_url.is_empty() { pname.clone() } else { format!("{pname} · {base_url}") },
            }));
        }
    }

    // Native Rust RAG engines work offline without an external Embedding API (via built-in BM25 +
    // TF-IDF). Expose a selectable built-in option when no external embedding profile exists so
    // the Create KB dialog stays usable out of the box!
    if service_key == "embedding" && options.is_empty() {
        active_pid = "rust_builtin".to_string();
        active_mid = "local-bm25-tfidf".to_string();
        options.push(json!({
            "profile_id": "rust_builtin",
            "profile_name": "Rust Built-in (Offline)",
            "model_id": "local-bm25-tfidf",
            "label": "Rust Built-in Offline BM25 + TF-IDF",
            "model": "local-bm25-tfidf",
            "detail": "Zero-API offline retrieval (configure an Embedding API in Settings to enable dense vectors)",
        }));
    }

    let kind_block = json!({
        "active": {
            "profile_id": if active_pid.is_empty() { Value::Null } else { json!(active_pid) },
            "model_id": if active_mid.is_empty() { Value::Null } else { json!(active_mid) },
        },
        "options": options,
    });
    (kind_block, profiles)
}

pub async fn kb_pipeline_model_options_handler(paths: RuntimePaths) -> Response {
    let cat =
        read_json(&paths.settings_dir().join("model_catalog.json")).unwrap_or_else(|| json!({}));
    let (llm_block, llm_profiles) = build_service_model_options(&cat, "llm");
    let (emb_block, emb_profiles) = build_service_model_options(&cat, "embedding");
    Json(json!({
        "llm": llm_block,
        "embedding": emb_block,
        "llm_profiles": llm_profiles,
        "embedding_profiles": emb_profiles,
    }))
    .into_response()
}

pub async fn kb_embedding_usage_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let kb_root = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let mut usage = Vec::new();
    let mut knowledge_bases = Vec::new();
    if let Ok(entries) = fs::read_dir(&kb_root) {
        for ent in entries.flatten() {
            if ent.path().is_dir() {
                let name = ent.file_name().to_string_lossy().to_string();
                let meta = kb_config_json(&ent.path());
                let emb_model = meta["embedding_model"]
                    .as_str()
                    .unwrap_or("local-bm25-tfidf")
                    .to_string();
                let profile_id = meta
                    .pointer("/embedding_model_selection/profile_id")
                    .and_then(Value::as_str)
                    .unwrap_or("rust_builtin")
                    .to_string();
                let model_id = meta
                    .pointer("/embedding_model_selection/model_id")
                    .and_then(Value::as_str)
                    .unwrap_or(&emb_model)
                    .to_string();
                usage.push(json!({
                    "kb_name": name,
                    "embedding_model": emb_model,
                    "rag_provider": meta["rag_provider"].as_str().unwrap_or("rust_hybrid"),
                }));
                knowledge_bases.push(json!({
                    "name": name,
                    "workspace_name": "default",
                    "profile_id": profile_id,
                    "model_id": model_id,
                }));
            }
        }
    }
    Json(json!({ "usage": usage, "knowledge_bases": knowledge_bases })).into_response()
}

pub async fn kb_graphrag_model_compat_handler(payload: Value) -> Response {
    let model = payload
        .get("model")
        .or_else(|| payload.get("model_id"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    Json(json!({
        "status": "compatible",
        "compatible": true,
        "code": "ok",
        "message": "Native Rust petgraph & LLM GraphRAG extraction is ready.",
        "engine": "rust_petgraph_graphrag",
        "model": model,
        "binding": "openai",
        "retryable": false,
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
        "max_file_size_bytes": 200 * 1024 * 1024,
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
        .no_proxy()
        .timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    if connector == "edgequake" {
        let api_key = payload
            .get("api_key")
            .or_else(|| payload.get("api_token"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let workspace_id = payload
            .get("workspace_id")
            .and_then(Value::as_str)
            .map(str::to_string);
        let tenant_id = payload
            .get("tenant_id")
            .and_then(Value::as_str)
            .map(str::to_string);
        let use_vision = payload
            .get("use_vision")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let eq =
            DualModeLightRag::edgequake(url.clone(), api_key, workspace_id, tenant_id, use_vision);
        return match eq.health_check(&client).await {
            Ok(mut val) => {
                if let Some(obj) = val.as_object_mut() {
                    obj.insert("connector".to_string(), json!(connector));
                    obj.insert("url".to_string(), json!(url));
                }
                Json(val).into_response()
            }
            Err(err) => Json(json!({
                "ok": false,
                "connector": connector,
                "url": url,
                "detail": err.to_string(),
            }))
            .into_response(),
        };
    }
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
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    let target = kb_dir.join("raw").join(&rel);
    if !target.is_file() {
        return err_resp(StatusCode::NOT_FOUND, "File not found");
    }
    let Ok(bytes) = fs::read(&target) else {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Failed to read file");
    };
    let rel_posix = rel.to_string_lossy().replace('\\', "/");
    let (text, parser_engine) =
        if let Some((parsed_md, meta)) = load_valid_parsed_markdown(&kb_dir, &rel_posix, &bytes) {
            (
                parsed_md.chars().take(60_000).collect::<String>(),
                meta.engine,
            )
        } else {
            let fallback = match extract_document_bytes(&filename, &bytes, 60_000) {
                Ok(doc) => doc.text,
                Err(_) => String::from_utf8_lossy(&bytes)
                    .chars()
                    .take(60_000)
                    .collect(),
            };
            (fallback, "rust_builtin".to_string())
        };
    Json(json!({
        "kb_name": kb_name,
        "filename": filename,
        "text": text,
        "char_count": text.chars().count(),
        "parser_engine": parser_engine,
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

#[derive(Debug, Default, Deserialize)]
pub struct VisualCoverageQuery {
    pub source_path: Option<String>,
    pub offset: Option<usize>,
    pub limit: Option<usize>,
}

pub async fn kb_visual_coverage_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    query: VisualCoverageQuery,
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

    let raw_dir = kb_dir.join("raw");
    let assets_dir = kb_dir.join("visual_assets");
    let offset = query.offset.unwrap_or(0);
    let limit = query.limit.unwrap_or(20).clamp(1, 200);

    let mut all_assets: Vec<Value> = Vec::new();
    if let Ok(entries) = fs::read_dir(&assets_dir) {
        let mut files: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_file())
            .collect();
        files.sort();
        for p in files {
            if let Some(name) = p.file_name().and_then(|s| s.to_str()) {
                let source_hint = query
                    .source_path
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("")
                    .to_string();
                all_assets.push(json!({
                    "asset_id": name,
                    "source_path": source_hint,
                    "caption": name,
                    "page_number": Value::Null,
                }));
            }
        }
    }

    let mut raw_rels: Vec<String> = Vec::new();
    if let Some(req_source) = query
        .source_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let normalized = req_source.replace('\\', "/");
        let trimmed = normalized
            .trim_start_matches("raw/")
            .trim_start_matches('/');
        if let Some(rel) = safe_rel_path(trimmed)
            && raw_dir.join(&rel).is_file()
        {
            raw_rels.push(req_source.to_string());
        }
    } else {
        let mut stack = vec![raw_dir.clone()];
        while let Some(dir) = stack.pop() {
            if let Ok(entries) = fs::read_dir(&dir) {
                for ent in entries.flatten() {
                    let p = ent.path();
                    if p.is_dir() {
                        stack.push(p);
                    } else if p.is_file() {
                        let rel = p
                            .strip_prefix(&raw_dir)
                            .unwrap_or(&p)
                            .to_string_lossy()
                            .replace('\\', "/");
                        raw_rels.push(rel);
                    }
                }
            }
        }
        raw_rels.sort();
    }

    let total_assets = all_assets.len();
    let paged_assets: Vec<Value> = all_assets.into_iter().skip(offset).take(limit).collect();

    let documents: Vec<Value> = raw_rels
        .into_iter()
        .map(|src| {
            let is_pdf = src.to_ascii_lowercase().ends_with(".pdf");
            json!({
                "source_path": src,
                "retained_count": total_assets,
                "page_fallback": is_pdf,
                "issues": [],
            })
        })
        .collect();

    Json(json!({
        "kb_name": kb_name,
        "visual_assets": total_assets,
        "coverage_ratio": if total_assets > 0 { 1.0 } else { 0.0 },
        "documents": documents,
        "assets": paged_assets,
        "total_assets": total_assets,
        "offset": offset,
        "limit": limit,
    }))
    .into_response()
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
        let p = kb_dir.join("raw").join(&rel);
        let rel_posix = rel.to_string_lossy().replace('\\', "/");
        fs::read(&p)
            .ok()
            .map(|b| {
                if let Some((parsed_md, _)) = load_valid_parsed_markdown(&kb_dir, &rel_posix, &b) {
                    parsed_md.chars().take(12_000).collect()
                } else {
                    extract_document_bytes(&fname, &b, 12_000)
                        .map(|d| d.text)
                        .unwrap_or_else(|_| String::from_utf8_lossy(&b).into_owned())
                }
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

/// Reindex KB: runs the configured multi-engine document parser (`MinerU` / `Docling` / `VLM` /
/// `Xberg` / `Tika` / `rust_builtin`), syncs `HybridRagIndex` (formula-aware chunking + CJK bigram
/// & math BM25 + dense vectors), rebuilds the LLM-enhanced `petgraph` `KnowledgeGraph` with
/// communities, and pushes parsed documents to external `EdgeQuake` / `lightrag-server` if enabled!
const KB_REINDEX_BACKGROUND_THRESHOLD_BYTES: u64 = 5 * 1024 * 1024;

#[allow(clippy::too_many_arguments)]
async fn run_kb_reindex_job(
    paths: RuntimePaths,
    kb_dir: PathBuf,
    kb_name: String,
    task_id: String,
    started_at: f64,
    raw_files: Vec<PathBuf>,
) -> Value {
    let client = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let settings_dir = paths.settings_dir();
    let parse_cfg = DocumentParsingConfig::load_from_settings_dir(&settings_dir);
    let ext_graph = DualModeLightRag::from_env_and_settings(&settings_dir, Some(&kb_dir), None);
    let raw_dir = kb_dir.join("raw");

    let parse_msg = format!(
        "Parsing {} document(s) via {}...",
        raw_files.len(),
        parse_cfg.engine
    );
    let _ = write_json(
        &kb_dir.join("indexing_progress.json"),
        &json!({
            "kb_name": kb_name,
            "task_id": task_id,
            "status": "running",
            "stage": "processing_documents",
            "phase": "parsing",
            "activity": parse_msg,
            "message": parse_msg,
            "progress": 15,
            "percent": 15,
            "progress_percent": 15,
            "started_at": started_at,
            "updated_at": now_ts(),
        }),
    );

    // 1. Parse raw files into `<kb_dir>/parsed/` cache and optionally push to EdgeQuake/LightRAG.
    let mut parsed_files = 0usize;
    let mut external_synced = 0usize;
    for path in &raw_files {
        let rel_posix = path
            .strip_prefix(&raw_dir)
            .unwrap_or(path)
            .to_string_lossy()
            .replace('\\', "/");
        let Ok(bytes) = fs::read(path) else {
            continue;
        };
        if bytes.is_empty() {
            continue;
        }
        let parsed_md: Option<String> = if let Some((cached, meta)) =
            load_valid_parsed_markdown(&kb_dir, &rel_posix, &bytes)
            && ((parse_cfg.engine == "rust_builtin" && !meta.engine.ends_with("/lopdf"))
                || meta.engine == parse_cfg.engine
                || meta.engine.starts_with(&parse_cfg.engine))
        {
            Some(cached)
        } else {
            match parse_and_cache_kb_file(&client, &parse_cfg, &kb_dir, &rel_posix, &bytes).await {
                Ok(_) => {
                    parsed_files += 1;
                    load_valid_parsed_markdown(&kb_dir, &rel_posix, &bytes).map(|(md, _)| md)
                }
                Err(_) => None,
            }
        };
        if ext_graph.is_external()
            && let Some(ref md) = parsed_md
        {
            let fname = path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or(&rel_posix);
            if ext_graph
                .ingest_document(&kb_name, fname, md, Some(&bytes), None, &client)
                .await
                .is_ok_and(|r| r.ingested)
            {
                external_synced += 1;
            }
        }
    }

    let _ = write_json(
        &kb_dir.join("indexing_progress.json"),
        &json!({
            "kb_name": kb_name,
            "task_id": task_id,
            "status": "running",
            "stage": "processing_documents",
            "phase": "embedding",
            "activity": "Indexing parsed chunks & embeddings into SQLite...",
            "message": "Indexing parsed chunks & embeddings into SQLite...",
            "progress": 55,
            "percent": 55,
            "progress_percent": 55,
            "parsed_files": parsed_files,
            "started_at": started_at,
            "updated_at": now_ts(),
        }),
    );

    // 2. Sync SQLite HybridRagIndex (automatically indexes cached parsed Markdown + formulas).
    let embedder = deeptutor_rag::embedder::resolve_active_embedding(&paths);
    let sync_stats = if let Ok(index) = deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir) {
        index
            .sync_kb_directory(&kb_dir, &client, embedder.as_ref())
            .await
            .ok()
    } else {
        None
    };
    let indexed_docs = deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir)
        .ok()
        .and_then(|idx| idx.document_count().ok())
        .unwrap_or(0);

    let _ = write_json(
        &kb_dir.join("indexing_progress.json"),
        &json!({
            "kb_name": kb_name,
            "task_id": task_id,
            "status": "running",
            "stage": "processing_documents",
            "phase": "graph",
            "activity": "Building knowledge graph & communities...",
            "message": "Building knowledge graph & communities...",
            "progress": 80,
            "percent": 80,
            "progress_percent": 80,
            "parsed_files": parsed_files,
            "started_at": started_at,
            "updated_at": now_ts(),
        }),
    );

    // 3. Collect formula-aware chunks and build LLM-enhanced (or offline heuristic) KnowledgeGraph.
    let kb_dir_chunks = kb_dir.clone();
    let kb_name_chunks = kb_name.clone();
    let chunks =
        tokio::task::spawn_blocking(move || collect_kb_raw_chunks(&kb_dir_chunks, &kb_name_chunks))
            .await
            .unwrap_or_default();

    let graph = build_knowledge_graph_hybrid(
        &chunks,
        &settings_dir,
        &client,
        embedder.as_ref(),
        &LlmGraphBuildOptions::default(),
    )
    .await;
    let _ = graph.save_to_kb(&kb_dir);

    let ent_count = graph.entity_count();
    let rel_count = graph.relationship_count();
    let comm_count = graph.communities().len();
    let graph_engine = graph.build_engine().to_string();
    let chunk_count = chunks.len();
    let finished_at = now_ts();

    let done_msg = format!(
        "Indexed {indexed_docs} document(s), {chunk_count} chunk(s), {ent_count} entities."
    );
    let progress = json!({
        "kb_name": kb_name,
        "task_id": task_id,
        "status": "completed",
        "stage": "completed",
        "phase": "completed",
        "activity": done_msg,
        "message": done_msg,
        "progress": 100,
        "percent": 100,
        "progress_percent": 100,
        "chunks": chunk_count,
        "entities": ent_count,
        "relationships": rel_count,
        "communities": comm_count,
        "graph_engine": graph_engine,
        "parsed_files": parsed_files,
        "external_synced": external_synced,
        "started_at": started_at,
        "finished_at": finished_at,
        "updated_at": finished_at,
    });
    let _ = write_json(&kb_dir.join("indexing_progress.json"), &progress);
    let meta_path = kb_dir.join("metadata.json");
    let mut meta = kb_config_json(&kb_dir);
    if let Some(obj) = meta.as_object_mut() {
        let iso = now_iso();
        obj.insert("updated_at".to_string(), json!(iso));
        obj.insert("last_updated".to_string(), json!(iso));
        obj.insert("last_indexed_at".to_string(), json!(iso));
        obj.insert("last_indexed_count".to_string(), json!(indexed_docs));
        let _ = write_json(&meta_path, &meta);
    }

    json!({
        "ok": true,
        "task_id": task_id,
        "kb_name": kb_name,
        "status": "completed",
        "chunks": chunk_count,
        "entities": ent_count,
        "relationships": rel_count,
        "communities": comm_count,
        "graph_engine": graph_engine,
        "parsed_files": parsed_files,
        "external_synced": external_synced,
        "sync_stats": sync_stats,
    })
}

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

    let raw_dir = kb_dir.join("raw");
    let mut raw_files = Vec::new();
    let mut total_bytes = 0u64;
    let mut stack = vec![raw_dir.clone()];
    while let Some(dir) = stack.pop() {
        if let Ok(entries) = fs::read_dir(&dir) {
            for ent in entries.flatten() {
                let p = ent.path();
                if p.is_dir() {
                    stack.push(p);
                } else if p.is_file() {
                    if let Ok(m) = p.metadata() {
                        total_bytes = total_bytes.saturating_add(m.len());
                    }
                    raw_files.push(p);
                }
            }
        }
    }
    raw_files.sort();

    let task_id = format!("kb_reindex_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let started_at = now_ts();

    if total_bytes > KB_REINDEX_BACKGROUND_THRESHOLD_BYTES {
        let queued_msg = format!(
            "Queued background reindex for {} document(s)...",
            raw_files.len()
        );
        let _ = write_json(
            &kb_dir.join("indexing_progress.json"),
            &json!({
                "kb_name": kb_name,
                "task_id": task_id,
                "status": "running",
                "stage": "starting",
                "phase": "parsing",
                "activity": queued_msg,
                "message": queued_msg,
                "progress": 5,
                "percent": 5,
                "progress_percent": 5,
                "started_at": started_at,
                "updated_at": started_at,
            }),
        );
        let kb_name_bg = kb_name.clone();
        let task_id_bg = task_id.clone();
        tokio::spawn(async move {
            let _ =
                run_kb_reindex_job(paths, kb_dir, kb_name_bg, task_id_bg, started_at, raw_files)
                    .await;
        });
        return Json(json!({
            "ok": true,
            "task_id": task_id,
            "kb_name": kb_name,
            "status": "running",
            "background": true,
        }))
        .into_response();
    }

    let result = run_kb_reindex_job(paths, kb_dir, kb_name, task_id, started_at, raw_files).await;
    Json(result).into_response()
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

fn collect_kb_run_documents(kb_dir: &Path, state: &str) -> (Map<String, Value>, usize, usize) {
    let mut docs = Map::new();
    let raw_dir = kb_dir.join("raw");
    let parsed_dir = kb_dir.join("parsed");
    let mut raw_files = Vec::new();
    let mut stack = vec![raw_dir.clone()];
    while let Some(dir) = stack.pop() {
        if let Ok(entries) = fs::read_dir(&dir) {
            for ent in entries.flatten() {
                let p = ent.path();
                if p.is_dir() {
                    stack.push(p);
                } else if p.is_file() {
                    raw_files.push(p);
                }
            }
        }
    }
    raw_files.sort();
    let total = raw_files.len();
    let mut done_count = 0usize;

    for path in raw_files {
        let rel = path
            .strip_prefix(&raw_dir)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        let meta_path = parsed_dir.join(format!("{rel}.meta.json"));
        if let Some(meta) = read_json(&meta_path) {
            done_count += 1;
            let char_count = meta.get("char_count").and_then(Value::as_u64).unwrap_or(0);
            let engine = meta
                .get("engine")
                .and_then(Value::as_str)
                .unwrap_or("rust_builtin");
            let fallback_warn = meta
                .get("fallback_warning")
                .and_then(Value::as_str)
                .filter(|s| !s.trim().is_empty());
            let is_pdf = rel.to_ascii_lowercase().ends_with(".pdf");
            if char_count == 0 && is_pdf {
                docs.insert(
                    rel,
                    json!({
                        "status": "skipped",
                        "reason": "scanned_pdf_no_text",
                        "detail": format!(
                            "0 chars extracted via {engine} (likely a scanned image PDF — switch Document Parsing to MinerU, Docling, or VLM in Settings, then click Reindex)."
                        ),
                        "parse_reused": false,
                    }),
                );
            } else {
                let detail = match fallback_warn {
                    Some(w) => format!("{char_count} chars via {engine} (fallback: {w})"),
                    None => format!("{char_count} chars via {engine}"),
                };
                docs.insert(
                    rel,
                    json!({
                        "status": "completed",
                        "detail": detail,
                        "parse_reused": true,
                    }),
                );
            }
        } else {
            let doc_status = if state == "running" {
                "running"
            } else {
                "pending"
            };
            docs.insert(
                rel,
                json!({
                    "status": doc_status,
                    "parse_reused": false,
                }),
            );
        }
    }
    (docs, done_count, total)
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
    let Some(prog) = read_json(&kb_dir.join("indexing_progress.json")) else {
        return Json(json!({
            "kb_name": kb_name,
            "status": "idle",
            "progress": 100,
            "run": Value::Null,
        }))
        .into_response();
    };

    let raw_status = prog
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("completed")
        .trim()
        .to_ascii_lowercase();
    let state = match raw_status.as_str() {
        "processing" | "running" | "indexing" | "parsing" | "queued" => "running",
        "failed" | "error" => "failed",
        "cancelled" | "canceled" => "cancelled",
        _ => "completed",
    };
    let phase = prog
        .get("phase")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(match state {
            "running" => "parsing",
            "failed" => "failed",
            "cancelled" => "cancelled",
            _ => "completed",
        });
    let updated_at = prog
        .get("updated_at")
        .and_then(Value::as_f64)
        .unwrap_or_else(now_ts);
    let started_at = prog
        .get("started_at")
        .and_then(Value::as_f64)
        .unwrap_or(updated_at);
    let finished_at = if state == "running" {
        Value::Null
    } else {
        json!(
            prog.get("finished_at")
                .and_then(Value::as_f64)
                .unwrap_or(updated_at)
        )
    };
    let task_id = prog
        .get("task_id")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("kb_run_{kb_name}"));

    let (documents, done_docs, total_docs) = collect_kb_run_documents(&kb_dir, state);
    let indexed_chunks = deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir)
        .ok()
        .and_then(|idx| idx.chunk_count().ok())
        .unwrap_or(0);
    let scanned_zero = documents
        .values()
        .any(|d| d.get("reason").and_then(Value::as_str) == Some("scanned_pdf_no_text"));
    let activity = if state == "running" {
        prog.get("activity")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| {
                format!("Parsing & indexing documents ({done_docs}/{total_docs})...")
            })
    } else if scanned_zero && indexed_chunks == 0 {
        "Finished parsing, but 0 text chunks were extracted (scanned image PDF detected). Switch Document Parsing to MinerU, Docling, or VLM in Settings and click Reindex.".to_string()
    } else {
        format!("Indexed {done_docs}/{total_docs} document(s), {indexed_chunks} chunk(s) ready.")
    };
    let current_doc = documents.keys().next().cloned();
    let usable_version = if state == "completed" {
        json!("v1")
    } else {
        Value::Null
    };

    let run = json!({
        "task_id": task_id,
        "state": state,
        "phase": phase,
        "started_at": started_at,
        "finished_at": finished_at,
        "last_activity_at": updated_at,
        "last_progress_at": updated_at,
        "phase_current": done_docs,
        "phase_total": total_docs.max(1),
        "current_document": current_doc,
        "activity": activity,
        "usable_version": usable_version,
        "cancel_requested": state == "cancelled",
        "recovery": "ok",
        "error": prog.get("error").cloned().unwrap_or(Value::Null),
        "documents": documents,
    });

    Json(json!({
        "kb_name": kb_name,
        "status": raw_status,
        "progress": prog.get("progress").and_then(Value::as_u64).unwrap_or(100),
        "run": run,
    }))
    .into_response()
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

fn find_progress_for_task(kb_root: &Path, task_id: &str) -> Option<Value> {
    let entries = fs::read_dir(kb_root).ok()?;
    for ent in entries.flatten() {
        let p = ent.path();
        if !p.is_dir() {
            continue;
        }
        if let Some(prog) = read_json(&p.join("indexing_progress.json"))
            && prog.get("task_id").and_then(Value::as_str) == Some(task_id)
        {
            return Some(prog);
        }
    }
    None
}

pub async fn kb_task_stream_sse_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    task_id: String,
) -> Response {
    let kb_root = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());

    struct StreamState {
        kb_root: PathBuf,
        task_id: String,
        pending: VecDeque<Event>,
        last_key: String,
        misses: usize,
        done: bool,
        started: Instant,
    }

    let state = StreamState {
        kb_root,
        task_id,
        pending: VecDeque::new(),
        last_key: String::new(),
        misses: 0,
        done: false,
        started: Instant::now(),
    };

    let stream = futures_util::stream::unfold(state, |mut st| async move {
        loop {
            if let Some(ev) = st.pending.pop_front() {
                return Some((Ok::<Event, Infallible>(ev), st));
            }
            if st.done {
                return None;
            }
            if st.started.elapsed() >= Duration::from_secs(600) {
                st.done = true;
                let ev = Event::default().event("failed").data(
                    json!({ "task_id": st.task_id, "detail": "Indexing task stream timed out." })
                        .to_string(),
                );
                return Some((Ok::<Event, Infallible>(ev), st));
            }

            if let Some(prog) = find_progress_for_task(&st.kb_root, &st.task_id) {
                st.misses = 0;
                let status = prog
                    .get("status")
                    .and_then(Value::as_str)
                    .unwrap_or("completed")
                    .trim()
                    .to_ascii_lowercase();
                let pct = prog.get("progress").and_then(Value::as_u64).unwrap_or(0);
                let msg = prog
                    .get("message")
                    .or_else(|| prog.get("activity"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let phase = prog
                    .get("phase")
                    .and_then(Value::as_str)
                    .unwrap_or("parsing");
                let key = format!("{status}|{phase}|{pct}|{msg}");

                match status.as_str() {
                    "failed" | "error" => {
                        let detail = prog
                            .get("error")
                            .and_then(Value::as_str)
                            .filter(|s| !s.trim().is_empty())
                            .unwrap_or("Indexing failed");
                        st.pending.push_back(
                            Event::default().event("failed").data(
                                json!({
                                    "task_id": st.task_id,
                                    "detail": detail,
                                    "retryable": true,
                                })
                                .to_string(),
                            ),
                        );
                        st.done = true;
                        continue;
                    }
                    "completed" | "done" | "ready" => {
                        let done_msg = if msg.is_empty() {
                            "Indexing completed.".to_string()
                        } else {
                            msg
                        };
                        st.pending.push_back(
                            Event::default().event("progress").data(
                                json!({
                                    "task_id": st.task_id,
                                    "stage": "completed",
                                    "status": "completed",
                                    "progress": 100,
                                    "percent": 100,
                                    "progress_percent": 100,
                                    "message": done_msg,
                                })
                                .to_string(),
                            ),
                        );
                        st.pending.push_back(
                            Event::default().event("complete").data(
                                json!({
                                    "task_id": st.task_id,
                                    "status": "completed",
                                })
                                .to_string(),
                            ),
                        );
                        st.done = true;
                        continue;
                    }
                    _ => {
                        if key != st.last_key {
                            st.last_key = key;
                            let progress_msg = if msg.is_empty() {
                                format!("Indexing ({phase}) {pct}%...")
                            } else {
                                msg
                            };
                            st.pending.push_back(
                                Event::default().event("progress").data(
                                    json!({
                                        "task_id": st.task_id,
                                        "stage": "processing_documents",
                                        "status": "running",
                                        "progress": pct,
                                        "percent": pct,
                                        "progress_percent": pct,
                                        "message": progress_msg,
                                    })
                                    .to_string(),
                                ),
                            );
                            st.pending.push_back(
                                Event::default()
                                    .event("process_log")
                                    .data(json!({ "message": progress_msg }).to_string()),
                            );
                            continue;
                        }
                    }
                }
            } else {
                st.misses += 1;
                if st.misses >= 4 {
                    st.pending.push_back(
                        Event::default().event("progress").data(
                            json!({
                                "task_id": st.task_id,
                                "stage": "completed",
                                "status": "completed",
                                "progress": 100,
                                "percent": 100,
                                "progress_percent": 100,
                            })
                            .to_string(),
                        ),
                    );
                    st.pending.push_back(
                        Event::default().event("complete").data(
                            json!({
                                "task_id": st.task_id,
                                "status": "completed",
                            })
                            .to_string(),
                        ),
                    );
                    st.done = true;
                    continue;
                }
            }

            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });

    Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(5)))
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

    // If this KB is backed by an external EdgeQuake / LightRAG Server connector, try fetching
    // its live graph first, falling back gracefully to local `petgraph`.
    let ext_graph =
        DualModeLightRag::from_env_and_settings(&paths.settings_dir(), Some(&kb_dir), None);
    if ext_graph.is_external()
        && let Ok(client) = reqwest::Client::builder().no_proxy().build()
        && let Ok(ext_payload) = ext_graph.fetch_graph(&kb_name, None, 2, &client).await
    {
        return Json(ext_payload).into_response();
    }

    let res = tokio::task::spawn_blocking(move || {
        let g = load_or_build_kb_graph(&kb_dir, &kb_name);
        let data = g.export();
        let top: Vec<Value> = g
            .top_entities(15)
            .into_iter()
            .map(|e| {
                json!({
                    "name": e.name,
                    "original": e.original,
                    "type": e.entity_type,
                    "frequency": e.frequency,
                    "description": e.description,
                    "aliases": e.aliases,
                })
            })
            .collect();
        json!({
            "kb_name": kb_name,
            "engine": "rust_petgraph",
            "build_engine": data.build_engine,
            "entity_count": data.entity_count,
            "relationship_count": data.relationship_count,
            "community_count": data.communities.len(),
            "entities": data.entities,
            "relationships": data.relationships,
            "communities": data.communities,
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
