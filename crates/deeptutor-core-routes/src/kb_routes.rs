//! Phase 3.3 – 3.5 native `/api/knowledge-bases/*` management, CRUD, file upload,
//! config, and multi-engine (`M-01`/`M-02`/`M-03`/`M-04`) search handlers,
//! matching `deeptutor/api/routers/knowledge.py` & `knowledge_base_config.py`.
//!
//! Routes handled natively (15 routes):
//! - `GET /api/knowledge-bases/health`
//! - `GET /api/knowledge-bases/configs`
//! - `GET /api/knowledge-bases/{kb_name}/config`
//! - `PUT /api/knowledge-bases/{kb_name}/config`
//! - `GET /api/knowledge-bases/default`
//! - `PUT /api/knowledge-bases/default/{kb_name}`
//! - `GET /api/knowledge-bases`
//! - `POST /api/knowledge-bases` (multipart create + optional initial files)
//! - `GET /api/knowledge-bases/{kb_name}`
//! - `DELETE /api/knowledge-bases/{kb_name}` & `POST /api/knowledge-bases/delete`
//! - `GET /api/knowledge-bases/{kb_name}/files`
//! - `POST /api/knowledge-bases/{kb_name}/folders`
//! - `POST /api/knowledge-bases/{kb_name}/upload`
//! - `DELETE /api/knowledge-bases/{kb_name}/files/{*filename}`
//! - `POST /api/knowledge-bases/{kb_name}/search` (`rust_hybrid`, `lightrag`, `graphrag`, `pageindex` + `rerank`)

use std::collections::BTreeSet;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::Multipart;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use serde::Deserialize;
use serde_json::{Map, Value, json};

const DEFAULT_RAG_PROVIDER: &str = "llamaindex";
pub(crate) const LARGE_UPLOAD_BG_THRESHOLD_BYTES: usize = 5 * 1024 * 1024;
const KNOWN_RAG_PROVIDERS: &[&str] = &[
    "rust_hybrid",
    "llamaindex",
    "lightrag",
    "lightrag_server",
    "edgequake",
    "graphrag",
    "pageindex",
    "ima",
    "obsidian",
    "marginnote4",
];

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn normalize_provider(raw: Option<&str>) -> String {
    let cleaned = raw.unwrap_or("").trim().to_ascii_lowercase();
    if cleaned.is_empty() {
        return DEFAULT_RAG_PROVIDER.to_string();
    }
    if cleaned == "lightrag-server" {
        return "lightrag_server".to_string();
    }
    if KNOWN_RAG_PROVIDERS.contains(&cleaned.as_str()) {
        cleaned
    } else {
        DEFAULT_RAG_PROVIDER.to_string()
    }
}

fn default_kb_config_doc() -> Value {
    json!({
        "defaults": {
            "default_kb": Value::Null,
            "rag_provider": DEFAULT_RAG_PROVIDER,
            "search_mode": "hybrid",
            "provider_modes": {},
        },
        "knowledge_bases": {},
    })
}

fn load_kb_config_doc(base_dir: &Path) -> Value {
    let mut doc = default_kb_config_doc();
    let cfg_path = base_dir.join("kb_config.json");
    if cfg_path.is_file()
        && let Ok(raw) = fs::read_to_string(&cfg_path)
        && let Ok(Value::Object(loaded)) = serde_json::from_str::<Value>(raw.trim())
    {
        if let Some(Value::Object(loaded_defaults)) = loaded.get("defaults")
            && let Some(Value::Object(def_obj)) = doc.get_mut("defaults")
        {
            for (k, v) in loaded_defaults {
                def_obj.insert(k.clone(), v.clone());
            }
        }
        if let Some(kbs) = loaded.get("knowledge_bases")
            && kbs.is_object()
        {
            doc["knowledge_bases"] = kbs.clone();
        }
    }

    if let Some(def) = doc.get_mut("defaults").and_then(Value::as_object_mut) {
        let norm = normalize_provider(def.get("rag_provider").and_then(Value::as_str));
        def.insert("rag_provider".to_string(), Value::String(norm));
    }

    if let Some(kbs) = doc
        .get_mut("knowledge_bases")
        .and_then(Value::as_object_mut)
    {
        for (_name, cfg) in kbs.iter_mut() {
            if let Some(obj) = cfg.as_object_mut() {
                let raw_p = obj
                    .get("rag_provider")
                    .and_then(Value::as_str)
                    .map(str::to_string);
                let norm = normalize_provider(raw_p.as_deref());
                if let Some(ref rp) = raw_p {
                    let trimmed = rp.trim().to_ascii_lowercase();
                    if !trimmed.is_empty()
                        && trimmed != "lightrag-server"
                        && !KNOWN_RAG_PROVIDERS.contains(&trimmed.as_str())
                    {
                        obj.insert("needs_reindex".to_string(), Value::Bool(true));
                    }
                }
                obj.insert("rag_provider".to_string(), Value::String(norm));
            }
        }
    }

    doc
}

fn save_kb_config_doc(base_dir: &Path, doc: &Value) -> Result<(), String> {
    fs::create_dir_all(base_dir).map_err(|e| e.to_string())?;
    let cfg_path = base_dir.join("kb_config.json");
    let serialized = serde_json::to_string_pretty(doc).map_err(|e| e.to_string())?;
    let tmp = cfg_path.with_extension(format!("json.tmp.{}", uuid::Uuid::new_v4().simple()));
    fs::write(&tmp, serialized).map_err(|e| e.to_string())?;
    fs::rename(&tmp, &cfg_path).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        e.to_string()
    })?;
    Ok(())
}

fn merged_kb_config(doc: &Value, kb_name: &str) -> Map<String, Value> {
    let defaults = doc.get("defaults").and_then(Value::as_object);
    let kb_obj = doc
        .get("knowledge_bases")
        .and_then(|v| v.get(kb_name))
        .and_then(Value::as_object);

    let mut merged = Map::new();
    merged.insert(
        "default_kb".to_string(),
        defaults
            .and_then(|d| d.get("default_kb"))
            .cloned()
            .unwrap_or(Value::Null),
    );
    merged.insert(
        "rag_provider".to_string(),
        Value::String(normalize_provider(
            defaults
                .and_then(|d| d.get("rag_provider"))
                .and_then(Value::as_str),
        )),
    );
    let default_mode = defaults
        .and_then(|d| d.get("search_mode"))
        .and_then(Value::as_str)
        .unwrap_or("hybrid");
    let kb_mode = kb_obj
        .and_then(|o| o.get("search_mode"))
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(default_mode);
    merged.insert(
        "search_mode".to_string(),
        Value::String(kb_mode.to_string()),
    );
    merged.insert(
        "needs_reindex".to_string(),
        Value::Bool(
            kb_obj
                .and_then(|o| o.get("needs_reindex"))
                .and_then(Value::as_bool)
                .unwrap_or(false),
        ),
    );
    if let Some(obj) = kb_obj {
        for (k, v) in obj {
            merged.insert(k.clone(), v.clone());
        }
    }
    let norm = normalize_provider(merged.get("rag_provider").and_then(Value::as_str));
    merged.insert("rag_provider".to_string(), Value::String(norm));
    merged
}

pub async fn kb_health_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let base_dir = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let cfg_file = base_dir.join("kb_config.json");
        let cfg_exists = cfg_file.is_file();
        let kb_count = if cfg_exists {
            fs::read_to_string(&cfg_file)
                .ok()
                .and_then(|raw| serde_json::from_str::<Value>(raw.trim()).ok())
                .and_then(|v| {
                    v.get("knowledge_bases")
                        .and_then(Value::as_object)
                        .map(|m| m.len())
                })
                .unwrap_or(0)
        } else {
            0
        };
        json!({
            "status": "ok",
            "config_file": cfg_file.display().to_string(),
            "config_exists": cfg_exists,
            "base_dir": base_dir.display().to_string(),
            "base_dir_exists": base_dir.is_dir(),
            "knowledge_bases_count": kb_count,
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

pub async fn get_all_kb_configs_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let base_dir = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || load_kb_config_doc(&base_dir)).await;
    match res {
        Ok(doc) => Json(doc).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn get_kb_config_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let base_dir = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let name_ret = kb_name.clone();
    let res = tokio::task::spawn_blocking(move || {
        let doc = load_kb_config_doc(&base_dir);
        merged_kb_config(&doc, &kb_name)
    })
    .await;
    match res {
        Ok(cfg) => {
            Json(json!({ "kb_name": name_ret, "config": Value::Object(cfg) })).into_response()
        }
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn put_kb_config_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    updates: Map<String, Value>,
) -> Response {
    let base_dir = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let name_ret = kb_name.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<Value, Response> {
        let mut doc = load_kb_config_doc(&base_dir);
        let current = merged_kb_config(&doc, &kb_name);

        // Reject silent rebinding of an already-bound embedding_* field.
        for (k, v) in &updates {
            if k.starts_with("embedding_")
                && let Some(existing) = current.get(k)
                && !existing.is_null()
                && existing.as_str() != Some("")
                && existing != v
            {
                return Err(err_resp(
                    StatusCode::CONFLICT,
                    "Change a knowledge base's embedding model through re-indexing.",
                ));
            }
        }

        let mut next_updates = updates;
        if let Some(raw_p) = next_updates.get("rag_provider").and_then(Value::as_str) {
            let trimmed = raw_p.trim().to_ascii_lowercase();
            let normalized = if trimmed == "lightrag-server" {
                "lightrag_server".to_string()
            } else {
                trimmed
            };
            if !KNOWN_RAG_PROVIDERS.contains(&normalized.as_str()) {
                return Err(err_resp(
                    StatusCode::BAD_REQUEST,
                    format!("Unknown RAG provider: {raw_p}"),
                ));
            }
            let cur_p = current
                .get("rag_provider")
                .and_then(Value::as_str)
                .unwrap_or(DEFAULT_RAG_PROVIDER);
            if normalized != cur_p {
                next_updates.insert("needs_reindex".to_string(), Value::Bool(true));
                next_updates
                    .entry("status".to_string())
                    .or_insert_with(|| Value::String("needs_reindex".to_string()));
            }
            next_updates.insert("rag_provider".to_string(), Value::String(normalized));
        }

        let kbs = doc
            .as_object_mut()
            .and_then(|o| o.get_mut("knowledge_bases"))
            .and_then(Value::as_object_mut)
            .ok_or_else(|| err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Malformed kb_config"))?;
        let entry = kbs
            .entry(kb_name.clone())
            .or_insert_with(|| {
                json!({
                    "path": kb_name,
                    "description": format!("Knowledge base: {kb_name}"),
                })
            })
            .as_object_mut()
            .ok_or_else(|| err_resp(StatusCode::INTERNAL_SERVER_ERROR, "Malformed KB entry"))?;
        for (k, v) in next_updates {
            entry.insert(k, v);
        }

        save_kb_config_doc(&base_dir, &doc)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let updated = merged_kb_config(&doc, &kb_name);
        Ok(Value::Object(updated))
    })
    .await;

    match res {
        Ok(Ok(cfg)) => Json(json!({
            "status": "success",
            "kb_name": name_ret,
            "config": cfg,
        }))
        .into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn get_default_kb_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let base_dir = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let doc = load_kb_config_doc(&base_dir);
        doc.get("defaults")
            .and_then(|d| d.get("default_kb"))
            .cloned()
            .unwrap_or(Value::Null)
    })
    .await;
    match res {
        Ok(val) => Json(json!({ "default_kb": val })).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn set_default_kb_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let base_dir = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let name_ret = kb_name.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<(), Response> {
        let mut doc = load_kb_config_doc(&base_dir);
        let exists_in_cfg = doc
            .get("knowledge_bases")
            .and_then(Value::as_object)
            .is_some_and(|m| m.contains_key(&kb_name));
        let exists_dir = base_dir.join(&kb_name).is_dir();
        if !exists_in_cfg && !exists_dir {
            return Err(err_resp(
                StatusCode::NOT_FOUND,
                format!("Knowledge base '{kb_name}' not found"),
            ));
        }
        if let Some(def) = doc.get_mut("defaults").and_then(Value::as_object_mut) {
            def.insert("default_kb".to_string(), Value::String(kb_name));
        }
        save_kb_config_doc(&base_dir, &doc)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(())
    })
    .await;
    match res {
        Ok(Ok(())) => Json(json!({ "status": "success", "default_kb": name_ret })).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct KbSearchPayload {
    pub query: String,
    #[serde(default = "default_search_mode")]
    pub mode: String,
    #[serde(default = "default_top_k")]
    pub top_k: usize,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub rerank: bool,
}

fn default_search_mode() -> String {
    "hybrid".to_string()
}

fn default_top_k() -> usize {
    5
}

fn validate_kb_name(kb_name: &str) -> Result<String, Response> {
    let trimmed = kb_name.trim();
    if trimmed.is_empty()
        || trimmed.chars().count() > 120
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed.starts_with('.')
        || trimmed.chars().any(char::is_control)
    {
        return Err(err_resp(
            StatusCode::BAD_REQUEST,
            "Invalid knowledge base name",
        ));
    }
    Ok(trimmed.to_string())
}

fn sanitize_rel_path(raw: &str) -> Result<PathBuf, Response> {
    let norm = raw.replace('\\', "/");
    let mut clean = PathBuf::new();
    for comp in Path::new(&norm).components() {
        match comp {
            Component::Normal(seg) => {
                let s = seg.to_string_lossy();
                if s.is_empty() || s.chars().any(char::is_control) {
                    return Err(err_resp(StatusCode::BAD_REQUEST, "Invalid relative path"));
                }
                clean.push(seg);
            }
            Component::CurDir => {}
            _ => {
                return Err(err_resp(StatusCode::FORBIDDEN, "Path traversal denied"));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(err_resp(StatusCode::BAD_REQUEST, "Empty relative path"));
    }
    Ok(clean)
}

fn guess_mime(path: &Path) -> Option<&'static str> {
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    Some(match ext.as_str() {
        "md" | "markdown" => "text/markdown",
        "txt" | "csv" | "log" => "text/plain",
        "json" => "application/json",
        "pdf" => "application/pdf",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "epub" => "application/epub+zip",
        "html" | "htm" => "text/html",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        _ => return None,
    })
}

fn count_files_recursive(dir: &Path) -> usize {
    if !dir.is_dir() {
        return 0;
    }
    let mut total = 0usize;
    let Ok(rd) = fs::read_dir(dir) else {
        return 0;
    };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.is_dir() {
            total += count_files_recursive(&p);
        } else if p.is_file() {
            total += 1;
        }
    }
    total
}

fn unix_secs_to_iso8601(secs: i64) -> String {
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

fn now_iso8601() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    unix_secs_to_iso8601(secs)
}

fn normalize_timestamp_field(val: &Value) -> Option<String> {
    if let Some(f) = val.as_f64() {
        return Some(unix_secs_to_iso8601(f as i64));
    }
    if let Some(i) = val.as_i64() {
        return Some(unix_secs_to_iso8601(i));
    }
    if let Some(s) = val.as_str() {
        let t = s.trim();
        if t.is_empty() {
            return None;
        }
        if t.chars().all(|c| c.is_ascii_digit() || c == '.')
            && let Ok(f) = t.parse::<f64>()
        {
            return Some(unix_secs_to_iso8601(f as i64));
        }
        return Some(t.to_string());
    }
    None
}

fn normalize_kb_metadata_timestamps(metadata: &mut Value) {
    let Some(obj) = metadata.as_object_mut() else {
        return;
    };
    for key in [
        "created_at",
        "updated_at",
        "last_updated",
        "last_indexed_at",
    ] {
        if let Some(cur) = obj.get(key).cloned() {
            match normalize_timestamp_field(&cur) {
                Some(iso) => {
                    obj.insert(key.to_string(), Value::String(iso));
                }
                None => {
                    obj.remove(key);
                }
            }
        }
    }
    if !obj.contains_key("last_updated")
        && let Some(updated) = obj.get("updated_at").cloned()
    {
        obj.insert("last_updated".to_string(), updated);
    }
}

fn build_kb_info(
    base_dir: &Path,
    doc: &Value,
    name: &str,
    default_kb: Option<&str>,
    is_admin: bool,
) -> Value {
    let kb_dir = base_dir.join(name);
    let raw_count = count_files_recursive(&kb_dir.join("raw"));
    let images_count = count_files_recursive(&kb_dir.join("images"));
    let content_lists_count = count_files_recursive(&kb_dir.join("content_list"));
    let rag_initialized = kb_dir
        .join(deeptutor_rag::index::RUST_RAG_INDEX_FILENAME)
        .is_file()
        || kb_dir.join("rag_storage").is_dir()
        || kb_dir
            .join(deeptutor_rag::pageindex::RUST_PAGEINDEX_FILENAME)
            .is_file();

    let meta_path = kb_dir.join("metadata.json");
    let mut metadata: Value = if meta_path.is_file() {
        fs::read_to_string(&meta_path)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_else(|| json!({ "name": name }))
    } else {
        json!({ "name": name })
    };
    normalize_kb_metadata_timestamps(&mut metadata);

    let progress_json: Option<Value> = fs::read_to_string(kb_dir.join("indexing_progress.json"))
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok());
    let (indexed_docs, indexed_chunks) = if kb_dir
        .join(deeptutor_rag::index::RUST_RAG_INDEX_FILENAME)
        .is_file()
    {
        deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir)
            .ok()
            .map(|idx| {
                (
                    idx.document_count().unwrap_or(0),
                    idx.chunk_count().unwrap_or(0),
                )
            })
            .unwrap_or((0, 0))
    } else {
        (0, 0)
    };

    if let Some(obj) = metadata.as_object_mut() {
        if !obj.contains_key("last_indexed_at")
            && let Some(ts) = progress_json
                .as_ref()
                .and_then(|p| p.get("updated_at"))
                .and_then(normalize_timestamp_field)
        {
            obj.insert("last_indexed_at".to_string(), Value::String(ts));
        }
        if rag_initialized || indexed_docs > 0 {
            obj.insert("last_indexed_count".to_string(), json!(indexed_docs));
        }
    }

    let cfg_entry = merged_kb_config(doc, name);
    let prog_status = progress_json
        .as_ref()
        .and_then(|p| p.get("status"))
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase());
    let status = match prog_status.as_deref() {
        Some("processing" | "running" | "indexing") => "processing".to_string(),
        Some("failed" | "error") => "error".to_string(),
        _ => cfg_entry
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("ready")
            .to_string(),
    };
    let rag_provider = metadata
        .get("rag_provider")
        .and_then(Value::as_str)
        .or_else(|| cfg_entry.get("rag_provider").and_then(Value::as_str))
        .unwrap_or(DEFAULT_RAG_PROVIDER)
        .to_string();
    let emb_model = metadata
        .get("embedding_model")
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("local-bm25-tfidf")
        .to_string();
    let active_sig = format!("{rag_provider}:{emb_model}");
    let index_versions: Vec<Value> = if rag_initialized || progress_json.is_some() {
        let created_ts = metadata
            .get("last_indexed_at")
            .or_else(|| metadata.get("last_updated"))
            .or_else(|| metadata.get("created_at"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(now_iso8601);
        let failure_summary = if raw_count > 0 && indexed_chunks == 0 && status != "processing" {
            Some(
                "0 text chunks indexed (likely scanned image PDF — switch Document Parsing to MinerU, Docling, or VLM in Settings and click Reindex).",
            )
        } else {
            None
        };
        let ver_state = if status == "processing" {
            "building"
        } else {
            "ready"
        };
        vec![json!({
            "version": "v1",
            "signature": active_sig,
            "provider": rag_provider,
            "state": ver_state,
            "model": emb_model,
            "embedding_model": emb_model,
            "binding": "rust_builtin",
            "created_at": created_ts,
            "ready": ver_state == "ready",
            "failure_summary": failure_summary,
        })]
    } else {
        Vec::new()
    };

    let progress_payload = if status == "processing" {
        let mut obj = progress_json
            .as_ref()
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let pct = obj.get("progress").and_then(Value::as_u64).unwrap_or(10);
        obj.entry("stage".to_string())
            .or_insert_with(|| json!("processing_documents"));
        obj.entry("percent".to_string())
            .or_insert_with(|| json!(pct));
        obj.entry("progress_percent".to_string())
            .or_insert_with(|| json!(pct));
        if !obj.contains_key("message")
            && let Some(act) = obj.get("activity").cloned()
        {
            obj.insert("message".to_string(), act);
        }
        Value::Object(obj)
    } else {
        Value::Null
    };

    let own_prefix = if is_admin { "admin:kb:" } else { "user:kb:" };
    json!({
        "id": format!("{own_prefix}{name}"),
        "name": name,
        "is_default": default_kb == Some(name),
        "statistics": {
            "raw_documents": raw_count,
            "images": images_count,
            "content_lists": content_lists_count,
            "rag_initialized": rag_initialized,
            "rag_provider": rag_provider,
            "indexed_documents": indexed_docs,
            "indexed_chunks": indexed_chunks,
            "needs_reindex": false,
            "active_match": raw_count == 0 || status == "processing",
            "active_signature": if index_versions.is_empty() { Value::Null } else { json!(active_sig) },
            "index_versions": index_versions,
        },
        "metadata": metadata,
        "path": kb_dir.display().to_string(),
        "status": status,
        "progress": progress_payload,
        "source": if is_admin { "admin" } else { "user" },
        "assigned": false,
        "read_only": false,
        "provenance_label": Value::Null,
        "available": true,
    })
}

/// `GET /api/knowledge-bases`
pub async fn list_kbs_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let base_dir = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let is_admin = user.is_admin();
    let res = tokio::task::spawn_blocking(move || {
        let doc = load_kb_config_doc(&base_dir);
        let mut names = BTreeSet::new();
        if let Some(obj) = doc.get("knowledge_bases").and_then(Value::as_object) {
            for k in obj.keys() {
                if !k.starts_with('.') {
                    names.insert(k.clone());
                }
            }
        }
        if let Ok(rd) = fs::read_dir(&base_dir) {
            for entry in rd.flatten() {
                if entry.path().is_dir() {
                    let n = entry.file_name().to_string_lossy().into_owned();
                    if !n.starts_with('.') {
                        names.insert(n);
                    }
                }
            }
        }
        let default_kb = doc
            .get("defaults")
            .and_then(|d| d.get("default_kb"))
            .and_then(Value::as_str)
            .map(str::to_string);
        names
            .iter()
            .map(|n| build_kb_info(&base_dir, &doc, n, default_kb.as_deref(), is_admin))
            .collect::<Vec<_>>()
    })
    .await;
    match res {
        Ok(list) => Json(list).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

/// `GET /api/knowledge-bases/{kb_name}`
pub async fn get_kb_detail_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let name = match validate_kb_name(&kb_name) {
        Ok(n) => n,
        Err(r) => return r,
    };
    let base_dir = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let is_admin = user.is_admin();
    let res = tokio::task::spawn_blocking(move || -> Option<Value> {
        let doc = load_kb_config_doc(&base_dir);
        let in_cfg = doc
            .get("knowledge_bases")
            .and_then(Value::as_object)
            .is_some_and(|m| m.contains_key(&name));
        let in_dir = base_dir.join(&name).is_dir();
        if !in_cfg && !in_dir {
            return None;
        }
        let default_kb = doc
            .get("defaults")
            .and_then(|d| d.get("default_kb"))
            .and_then(Value::as_str)
            .map(str::to_string);
        Some(build_kb_info(
            &base_dir,
            &doc,
            &name,
            default_kb.as_deref(),
            is_admin,
        ))
    })
    .await;
    match res {
        Ok(Some(info)) => Json(info).into_response(),
        Ok(None) => err_resp(
            StatusCode::NOT_FOUND,
            format!("Knowledge base '{kb_name}' not found"),
        ),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

/// `POST /api/knowledge-bases` (multipart form: `name`, optional `rag_provider`, `search_mode`, `files`)
pub async fn create_kb_multipart_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    mut multipart: Multipart,
) -> Response {
    let mut name = String::new();
    let mut rag_provider = DEFAULT_RAG_PROVIDER.to_string();
    let mut search_mode = String::new();
    let mut embedding_model_selection: Option<Value> = None;
    let mut uploads: Vec<(String, Vec<u8>)> = Vec::new();
    let mut rel_paths: Vec<String> = Vec::new();

    while let Ok(Some(field)) = multipart.next_field().await {
        let field_name = field.name().unwrap_or("").to_string();
        match field_name.as_str() {
            "name" => {
                if let Ok(v) = field.text().await {
                    name = v.trim().to_string();
                }
            }
            "rag_provider" => {
                if let Ok(v) = field.text().await
                    && !v.trim().is_empty()
                {
                    rag_provider = normalize_provider(Some(&v));
                }
            }
            "search_mode" => {
                if let Ok(v) = field.text().await {
                    search_mode = v.trim().to_ascii_lowercase();
                }
            }
            "embedding_model" => {
                if let Ok(v) = field.text().await
                    && let Ok(parsed) = serde_json::from_str::<Value>(v.trim())
                {
                    embedding_model_selection = Some(parsed);
                }
            }
            "rel_paths" => {
                if let Ok(v) = field.text().await {
                    rel_paths.push(v.trim().to_string());
                }
            }
            "files" => {
                let fname = field.file_name().unwrap_or("").trim().to_string();
                if let Ok(bytes) = field.bytes().await
                    && !fname.is_empty()
                    && !bytes.is_empty()
                {
                    uploads.push((fname, bytes.to_vec()));
                }
            }
            _ => {}
        }
    }

    let kb_name = match validate_kb_name(&name) {
        Ok(n) => n,
        Err(r) => return r,
    };
    let base_dir = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let kb_dir = base_dir.join(&kb_name);
    if kb_dir.exists() {
        return err_resp(
            StatusCode::BAD_REQUEST,
            format!("Knowledge base '{kb_name}' already exists"),
        );
    }

    let raw_dir = kb_dir.join("raw");
    if let Err(e) = fs::create_dir_all(&raw_dir) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }

    let mut total_upload_bytes = 0usize;
    let mut saved_files = Vec::new();
    for (idx, (fname, bytes)) in uploads.into_iter().enumerate() {
        total_upload_bytes += bytes.len();
        let chosen_rel = rel_paths
            .get(idx)
            .map(String::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(fname.as_str());
        let rel = match sanitize_rel_path(chosen_rel) {
            Ok(p) => p,
            Err(r) => return r,
        };
        let target = raw_dir.join(&rel);
        if let Some(parent) = target.parent()
            && let Err(e) = fs::create_dir_all(parent)
        {
            return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
        if let Err(e) = fs::write(&target, &bytes) {
            return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
        saved_files.push(rel.to_string_lossy().replace('\\', "/"));
    }

    let now_iso = now_iso8601();
    let mut meta = json!({
        "name": kb_name,
        "type": "standard",
        "rag_provider": rag_provider,
        "created_at": now_iso,
        "updated_at": now_iso,
        "last_updated": now_iso,
    });
    if let (Some(obj), Some(emb_sel)) = (meta.as_object_mut(), embedding_model_selection) {
        if let Some(mid) = emb_sel.get("model_id").and_then(Value::as_str) {
            obj.insert("embedding_model".to_string(), json!(mid));
        }
        obj.insert("embedding_model_selection".to_string(), emb_sel);
    }
    let _ = fs::write(
        kb_dir.join("metadata.json"),
        serde_json::to_string_pretty(&meta).unwrap_or_default(),
    );

    let mut doc = load_kb_config_doc(&base_dir);
    if let Some(kbs) = doc
        .get_mut("knowledge_bases")
        .and_then(Value::as_object_mut)
    {
        let mut entry = Map::new();
        entry.insert("path".into(), Value::String(kb_name.clone()));
        entry.insert("rag_provider".into(), Value::String(rag_provider));
        entry.insert("status".into(), Value::String("ready".into()));
        if !search_mode.is_empty() {
            entry.insert("search_mode".into(), Value::String(search_mode));
        }
        kbs.insert(kb_name.clone(), Value::Object(entry));
    }
    if let Err(e) = save_kb_config_doc(&base_dir, &doc) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }

    let mut parse_reports = Vec::new();
    let task_id = if !saved_files.is_empty() {
        let tid = format!("kb_create_{}", uuid::Uuid::new_v4().simple());
        if total_upload_bytes > LARGE_UPLOAD_BG_THRESHOLD_BYTES {
            write_kb_indexing_progress(
                &kb_dir,
                &kb_name,
                &tid,
                "processing",
                15,
                saved_files.len(),
            );
            let bg_paths = paths.clone();
            let bg_kb_dir = kb_dir.clone();
            let bg_kb_name = kb_name.clone();
            let bg_files = saved_files.clone();
            let bg_tid = tid.clone();
            tokio::spawn(async move {
                if let Ok(client) = reqwest::Client::builder().no_proxy().build() {
                    let _ = run_kb_parse_and_sync(
                        &bg_paths,
                        &bg_kb_dir,
                        &bg_kb_name,
                        &bg_files,
                        &client,
                    )
                    .await;
                }
                write_kb_indexing_progress(
                    &bg_kb_dir,
                    &bg_kb_name,
                    &bg_tid,
                    "completed",
                    100,
                    bg_files.len(),
                );
            });
        } else if let Ok(client) = reqwest::Client::builder().no_proxy().build() {
            parse_reports =
                run_kb_parse_and_sync(&paths, &kb_dir, &kb_name, &saved_files, &client).await;
        }
        Value::String(tid)
    } else {
        Value::Null
    };

    let msg = if saved_files.is_empty() {
        format!("Knowledge base '{kb_name}' created (no documents yet).")
    } else if total_upload_bytes > LARGE_UPLOAD_BG_THRESHOLD_BYTES {
        format!(
            "Knowledge base '{kb_name}' created; indexing {} large file(s) in background.",
            saved_files.len()
        )
    } else {
        format!(
            "Knowledge base '{kb_name}' created and indexed {} file(s).",
            saved_files.len()
        )
    };
    Json(json!({
        "message": msg,
        "name": kb_name,
        "files": saved_files,
        "task_id": task_id,
        "parsing": parse_reports,
    }))
    .into_response()
}

pub(crate) fn write_kb_indexing_progress(
    kb_dir: &Path,
    kb_name: &str,
    task_id: &str,
    status: &str,
    progress: u32,
    file_count: usize,
) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    let path = kb_dir.join("indexing_progress.json");
    let prev: Option<Value> = fs::read_to_string(&path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok());
    let started_at = prev
        .as_ref()
        .filter(|p| p.get("task_id").and_then(Value::as_str) == Some(task_id))
        .and_then(|p| p.get("started_at").and_then(Value::as_f64))
        .unwrap_or(now);
    let finished_at = if matches!(status, "completed" | "failed" | "cancelled") {
        json!(now)
    } else {
        Value::Null
    };
    let body = json!({
        "kb_name": kb_name,
        "task_id": task_id,
        "status": status,
        "progress": progress,
        "files": file_count,
        "started_at": started_at,
        "finished_at": finished_at,
        "updated_at": now,
    });
    let _ = fs::write(
        &path,
        serde_json::to_string_pretty(&body).unwrap_or_default(),
    );
}

/// Run the configured multi-engine document parsing pipeline (`MinerU` / `Docling` / `Tika` /
/// `VLM` / `Xberg` / `rust_builtin`) for newly uploaded files, persist high-fidelity Markdown
/// caches under `<kb_dir>/parsed/`, synchronize the native SQLite `HybridRagIndex`, and push
/// documents into any configured external `EdgeQuake` / `lightrag-server` engine.
pub(crate) async fn run_kb_parse_and_sync(
    paths: &RuntimePaths,
    kb_dir: &Path,
    kb_name: &str,
    rel_files: &[String],
    client: &reqwest::Client,
) -> Vec<Value> {
    let parse_cfg = deeptutor_docs::pipeline::DocumentParsingConfig::load_from_settings_dir(
        &paths.settings_dir(),
    );
    let ext_graph = deeptutor_rag::lightrag::DualModeLightRag::from_env_and_settings(
        &paths.settings_dir(),
        Some(kb_dir),
        None,
    );

    let mut reports = Vec::with_capacity(rel_files.len());
    for rel in rel_files {
        let raw_path = kb_dir.join("raw").join(rel);
        let Ok(bytes) = fs::read(&raw_path) else {
            continue;
        };
        if bytes.is_empty() {
            continue;
        }
        match deeptutor_docs::pipeline::parse_and_cache_kb_file(
            client, &parse_cfg, kb_dir, rel, &bytes,
        )
        .await
        {
            Ok(meta) => {
                let mut ext_ingested = false;
                if ext_graph.is_external() {
                    let md_text =
                        deeptutor_docs::pipeline::load_valid_parsed_markdown(kb_dir, rel, &bytes)
                            .map(|(md, _)| md)
                            .unwrap_or_default();
                    let fname = Path::new(rel)
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or(rel.as_str());
                    if let Ok(ing) = ext_graph
                        .ingest_document(kb_name, fname, &md_text, Some(&bytes), None, client)
                        .await
                    {
                        ext_ingested = ing.ingested;
                    }
                }
                reports.push(json!({
                    "file": rel,
                    "engine": meta.engine,
                    "format": meta.format,
                    "fallback_warning": meta.fallback_warning,
                    "external_ingested": ext_ingested,
                }));
            }
            Err(err) => {
                reports.push(json!({
                    "file": rel,
                    "engine": parse_cfg.engine,
                    "error": err.to_string(),
                }));
            }
        }
    }

    if let Ok(index) = deeptutor_rag::index::HybridRagIndex::open_for_kb(kb_dir) {
        let embedder = deeptutor_rag::embedder::resolve_active_embedding(paths);
        let _ = index
            .sync_kb_directory(kb_dir, client, embedder.as_ref())
            .await;
        touch_kb_indexed_timestamps(kb_dir);
    }

    reports
}

fn touch_kb_indexed_timestamps(kb_dir: &Path) {
    let meta_path = kb_dir.join("metadata.json");
    let mut meta: Value = fs::read_to_string(&meta_path)
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_else(|| json!({}));
    normalize_kb_metadata_timestamps(&mut meta);
    let now_iso = now_iso8601();
    if let Some(obj) = meta.as_object_mut() {
        obj.insert("updated_at".to_string(), Value::String(now_iso.clone()));
        obj.insert("last_updated".to_string(), Value::String(now_iso.clone()));
        obj.insert("last_indexed_at".to_string(), Value::String(now_iso));
    }
    let _ = fs::write(
        &meta_path,
        serde_json::to_string_pretty(&meta).unwrap_or_default(),
    );
}

#[derive(Debug, Deserialize)]
pub struct DeleteKbBodyPayload {
    pub name: String,
}

/// `DELETE /api/knowledge-bases/{kb_name}` and `POST /api/knowledge-bases/delete`
pub async fn delete_kb_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let name = match validate_kb_name(&kb_name) {
        Ok(n) => n,
        Err(r) => return r,
    };
    let base_dir = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let name_ret = name.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<(), Response> {
        let mut doc = load_kb_config_doc(&base_dir);
        let kb_dir = base_dir.join(&name);
        let in_cfg = doc
            .get("knowledge_bases")
            .and_then(Value::as_object)
            .is_some_and(|m| m.contains_key(&name));
        if !in_cfg && !kb_dir.exists() {
            return Err(err_resp(
                StatusCode::NOT_FOUND,
                format!("Knowledge base '{name}' not found"),
            ));
        }
        if kb_dir.exists() {
            fs::remove_dir_all(&kb_dir)
                .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        }
        if let Some(kbs) = doc
            .get_mut("knowledge_bases")
            .and_then(Value::as_object_mut)
        {
            kbs.remove(&name);
        }
        if let Some(def) = doc.get_mut("defaults").and_then(Value::as_object_mut)
            && def.get("default_kb").and_then(Value::as_str) == Some(name.as_str())
        {
            def.insert("default_kb".into(), Value::Null);
        }
        save_kb_config_doc(&base_dir, &doc)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(())
    })
    .await;

    match res {
        Ok(Ok(())) => Json(json!({
            "message": format!("Knowledge base '{name_ret}' deleted successfully")
        }))
        .into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

/// `GET /api/knowledge-bases/{kb_name}/files`
pub async fn list_kb_files_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
) -> Response {
    let name = match validate_kb_name(&kb_name) {
        Ok(n) => n,
        Err(r) => return r,
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&name);
    let res = tokio::task::spawn_blocking(move || -> Result<Vec<Value>, Response> {
        if !kb_dir.is_dir() {
            return Err(err_resp(
                StatusCode::NOT_FOUND,
                format!("Knowledge base '{name}' not found"),
            ));
        }
        let raw_dir = kb_dir.join("raw");
        if !raw_dir.is_dir() {
            return Ok(Vec::new());
        }
        let mut entries: Vec<(String, PathBuf, bool)> = Vec::new();
        fn walk(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf, bool)>) {
            let Ok(rd) = fs::read_dir(dir) else {
                return;
            };
            for e in rd.flatten() {
                let p = e.path();
                if let Ok(rel) = p.strip_prefix(root) {
                    let rel_posix = rel.to_string_lossy().replace('\\', "/");
                    let is_dir = p.is_dir();
                    out.push((rel_posix, p.clone(), is_dir));
                    if is_dir {
                        walk(root, &p, out);
                    }
                }
            }
        }
        walk(&raw_dir, &raw_dir, &mut entries);
        entries.sort_by_key(|a| a.0.to_ascii_lowercase());

        let mut out = Vec::with_capacity(entries.len());
        for (rel, path, is_dir) in entries {
            if is_dir {
                out.push(json!({ "name": rel, "type": "folder" }));
            } else if let Ok(meta) = fs::metadata(&path) {
                let modified = meta
                    .modified()
                    .ok()
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map(|d| d.as_secs_f64())
                    .unwrap_or(0.0);
                out.push(json!({
                    "name": rel,
                    "type": "file",
                    "size": meta.len(),
                    "modified": modified,
                    "mime_type": guess_mime(&path),
                }));
            }
        }
        Ok(out)
    })
    .await;

    match res {
        Ok(Ok(files)) => Json(json!({ "files": files })).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateKbFolderPayload {
    pub path: String,
}

/// `POST /api/knowledge-bases/{kb_name}/folders`
pub async fn create_kb_folder_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: CreateKbFolderPayload,
) -> Response {
    let name = match validate_kb_name(&kb_name) {
        Ok(n) => n,
        Err(r) => return r,
    };
    let rel = match sanitize_rel_path(&payload.path) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&name);
    if !kb_dir.is_dir() {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Knowledge base '{name}' not found"),
        );
    }
    let target = kb_dir.join("raw").join(&rel);
    if let Err(e) = fs::create_dir_all(&target) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }
    Json(json!({
        "status": "ok",
        "path": rel.to_string_lossy().replace('\\', "/"),
    }))
    .into_response()
}

/// `POST /api/knowledge-bases/{kb_name}/upload`
pub async fn upload_kb_files_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    mut multipart: Multipart,
) -> Response {
    let name = match validate_kb_name(&kb_name) {
        Ok(n) => n,
        Err(r) => return r,
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&name);
    if !kb_dir.is_dir() {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Knowledge base '{name}' not found"),
        );
    }
    if !deeptutor_rag::index::is_native_searchable_kb(&kb_dir) {
        return err_resp(
            StatusCode::CONFLICT,
            format!(
                "Knowledge base '{name}' is connected to an external resource and has no local files."
            ),
        );
    }

    let mut dest_subdir: Option<PathBuf> = None;
    let mut uploads: Vec<(String, Vec<u8>)> = Vec::new();
    let mut rel_paths: Vec<String> = Vec::new();
    while let Ok(Some(field)) = multipart.next_field().await {
        let field_name = field.name().unwrap_or("").to_string();
        if field_name == "dest_subdir" {
            if let Ok(v) = field.text().await
                && !v.trim().is_empty()
            {
                dest_subdir = match sanitize_rel_path(&v) {
                    Ok(p) => Some(p),
                    Err(r) => return r,
                };
            }
        } else if field_name == "rel_paths" {
            if let Ok(v) = field.text().await {
                rel_paths.push(v.trim().to_string());
            }
        } else if field_name == "files" || field.file_name().is_some() {
            let fname = field.file_name().unwrap_or("").trim().to_string();
            if let Ok(bytes) = field.bytes().await
                && !fname.is_empty()
            {
                uploads.push((fname, bytes.to_vec()));
            }
        }
    }
    if uploads.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "No files uploaded");
    }

    let raw_dir = kb_dir.join("raw");
    if let Err(e) = fs::create_dir_all(&raw_dir) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }

    let mut total_upload_bytes = 0usize;
    let mut saved = Vec::new();
    for (idx, (fname, bytes)) in uploads.into_iter().enumerate() {
        total_upload_bytes += bytes.len();
        let chosen_rel = rel_paths
            .get(idx)
            .map(String::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(fname.as_str());
        let rel = match sanitize_rel_path(chosen_rel) {
            Ok(p) => match &dest_subdir {
                Some(sub) => sub.join(p),
                None => p,
            },
            Err(r) => return r,
        };
        let target = raw_dir.join(&rel);
        if let Some(parent) = target.parent()
            && let Err(e) = fs::create_dir_all(parent)
        {
            return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
        if let Err(e) = fs::write(&target, &bytes) {
            return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
        saved.push(rel.to_string_lossy().replace('\\', "/"));
    }

    let task_id = format!("kb_upload_{}", uuid::Uuid::new_v4().simple());
    let mut parse_reports = Vec::new();
    if total_upload_bytes > LARGE_UPLOAD_BG_THRESHOLD_BYTES {
        write_kb_indexing_progress(&kb_dir, &name, &task_id, "processing", 15, saved.len());
        let bg_paths = paths.clone();
        let bg_kb_dir = kb_dir.clone();
        let bg_name = name.clone();
        let bg_files = saved.clone();
        let bg_tid = task_id.clone();
        tokio::spawn(async move {
            if let Ok(client) = reqwest::Client::builder().no_proxy().build() {
                let _ = run_kb_parse_and_sync(&bg_paths, &bg_kb_dir, &bg_name, &bg_files, &client)
                    .await;
            }
            write_kb_indexing_progress(
                &bg_kb_dir,
                &bg_name,
                &bg_tid,
                "completed",
                100,
                bg_files.len(),
            );
        });
    } else if let Ok(client) = reqwest::Client::builder().no_proxy().build() {
        parse_reports = run_kb_parse_and_sync(&paths, &kb_dir, &name, &saved, &client).await;
    }

    Json(json!({
        "message": format!("Uploaded {} files and updated native Rust index.", saved.len()),
        "files": saved,
        "task_id": task_id,
        "parsing": parse_reports,
    }))
    .into_response()
}

/// `DELETE /api/knowledge-bases/{kb_name}/files/{*filename}`
pub async fn delete_kb_file_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    filename: String,
) -> Response {
    let name = match validate_kb_name(&kb_name) {
        Ok(n) => n,
        Err(r) => return r,
    };
    let rel = match sanitize_rel_path(&filename) {
        Ok(p) => p,
        Err(r) => return r,
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&name);
    let rel_posix = rel.to_string_lossy().replace('\\', "/");
    let rel_for_task = rel_posix.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<bool, Response> {
        let raw_dir = kb_dir.join("raw");
        let target = raw_dir.join(&rel);
        if !target.is_file() {
            return Err(err_resp(StatusCode::NOT_FOUND, "File not found"));
        }
        fs::remove_file(&target)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        deeptutor_docs::pipeline::remove_parsed_cache(&kb_dir, &rel_for_task);
        let was_indexed = if kb_dir
            .join(deeptutor_rag::index::RUST_RAG_INDEX_FILENAME)
            .is_file()
        {
            deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir)
                .ok()
                .and_then(|idx| idx.remove_document(&rel_for_task).ok())
                .unwrap_or(false)
        } else {
            false
        };
        Ok(was_indexed)
    })
    .await;

    match res {
        Ok(Ok(was_indexed)) => Json(json!({
            "status": "ok",
            "path": rel_posix,
            "was_indexed": was_indexed,
        }))
        .into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

/// Execute native multi-engine KB search:
/// - `rust_hybrid` / `llamaindex` (default): `M-01` persistent SQLite BM25 + dense vector RRF
/// - `lightrag`: `M-02` dual-mode LightRAG entity/relation dual-level graph or external HTTP
/// - `graphrag`: `M-03` dual-mode GraphRAG BM25 + entity graph or external HTTP
/// - `pageindex`: `M-04` hierarchical document tree search
///
/// Optional `rerank: true` applies `M-04` dual-mode HTTP/local reranker.
pub async fn search_kb_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    kb_name: String,
    payload: KbSearchPayload,
) -> Response {
    let name = match validate_kb_name(&kb_name) {
        Ok(n) => n,
        Err(r) => return r,
    };
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&name);
    if !kb_dir.is_dir() {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Knowledge base '{name}' not found"),
        );
    }

    let client = match reqwest::Client::builder().no_proxy().build() {
        Ok(c) => c,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let embedder = deeptutor_rag::embedder::resolve_active_embedding(&paths);
    let rerank_profile = deeptutor_rag::rerank::resolve_active_rerank(&paths);
    let provider = payload
        .provider
        .as_deref()
        .unwrap_or("rust_hybrid")
        .trim()
        .to_ascii_lowercase();

    let fetch_k = if payload.rerank {
        (payload.top_k * 3).clamp(payload.top_k, 50)
    } else {
        payload.top_k
    };

    match provider.as_str() {
        "lightrag" | "lightrag_server" | "lightrag-server" | "edgequake" => {
            let engine = deeptutor_rag::lightrag::DualModeLightRag::from_env_and_settings(
                &paths.settings_dir(),
                Some(&kb_dir),
                Some(provider.as_str()),
            );
            match engine
                .search(
                    &kb_dir,
                    &name,
                    &payload.query,
                    &payload.mode,
                    fetch_k,
                    &client,
                    embedder.as_ref(),
                )
                .await
            {
                Ok(mut res) => {
                    let mut rerank_engine = Value::Null;
                    if payload.rerank
                        && let Ok((hits, eng)) = deeptutor_rag::rerank::rerank_hits(
                            &payload.query,
                            res.hits.clone(),
                            payload.top_k,
                            &client,
                            rerank_profile.as_ref(),
                        )
                        .await
                    {
                        res.hits = hits;
                        rerank_engine = Value::String(eng.to_string());
                    }
                    let reported_provider = if provider == "edgequake" || res.engine == "edgequake"
                    {
                        "edgequake"
                    } else {
                        "lightrag"
                    };
                    let mut val = serde_json::to_value(res).unwrap_or_else(|_| json!({}));
                    if let Some(obj) = val.as_object_mut() {
                        obj.insert("provider".into(), Value::String(reported_provider.into()));
                        obj.insert("rerank_engine".into(), rerank_engine);
                    }
                    Json(val).into_response()
                }
                Err(deeptutor_rag::RagError::InvalidInput(msg)) => {
                    err_resp(StatusCode::BAD_REQUEST, msg)
                }
                Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            }
        }
        "pageindex" => {
            let kb_dir_clone = kb_dir.clone();
            let name_clone = name.clone();
            let query_clone = payload.query.clone();
            let search_res = tokio::task::spawn_blocking(move || {
                deeptutor_rag::pageindex::search_pageindex(
                    &kb_dir_clone,
                    &name_clone,
                    &query_clone,
                    fetch_k,
                )
            })
            .await;
            match search_res {
                Ok(Ok(mut res)) => {
                    let mut rerank_engine = Value::Null;
                    if payload.rerank
                        && let Ok((hits, eng)) = deeptutor_rag::rerank::rerank_hits(
                            &payload.query,
                            res.hits.clone(),
                            payload.top_k,
                            &client,
                            rerank_profile.as_ref(),
                        )
                        .await
                    {
                        res.hits = hits;
                        rerank_engine = Value::String(eng.to_string());
                    }
                    let mut val = serde_json::to_value(res).unwrap_or_else(|_| json!({}));
                    if let Some(obj) = val.as_object_mut() {
                        obj.insert("rerank_engine".into(), rerank_engine);
                    }
                    Json(val).into_response()
                }
                Ok(Err(deeptutor_rag::RagError::InvalidInput(msg))) => {
                    err_resp(StatusCode::BAD_REQUEST, msg)
                }
                Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
                Err(e) => err_resp(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("Join error: {e}"),
                ),
            }
        }
        "graphrag" => {
            let index = match deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir) {
                Ok(idx) => idx,
                Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            };
            let _ = index
                .sync_kb_directory(&kb_dir, &client, embedder.as_ref())
                .await;
            let raw_chunks = index.load_all_chunks().unwrap_or_default();
            let mut graph_idx = deeptutor_docs::dual_mode::BuiltInGraphIndex::new();
            for (_, _, fname, idx, text) in &raw_chunks {
                graph_idx.ingest_document(&format!("{fname}#{idx}"), text, 900, 150);
            }
            let engine = deeptutor_docs::dual_mode::DualModeGraphRag::from_env();
            match engine
                .query(
                    &name,
                    &payload.query,
                    &payload.mode,
                    payload.top_k,
                    Some(&graph_idx),
                )
                .await
            {
                Ok(res) => Json(json!({
                    "query": payload.query,
                    "kb_name": name,
                    "provider": "graphrag",
                    "engine": res.engine,
                    "mode": res.mode,
                    "related_entities": res.related_entities,
                    "edges": res.edges,
                    "hits": res.hits,
                }))
                .into_response(),
                Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            }
        }
        _ => {
            let index = match deeptutor_rag::index::HybridRagIndex::open_for_kb(&kb_dir) {
                Ok(idx) => idx,
                Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            };
            if let Err(e) = index
                .sync_kb_directory(&kb_dir, &client, embedder.as_ref())
                .await
            {
                return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
            }
            match index
                .search(
                    &name,
                    &payload.query,
                    &payload.mode,
                    fetch_k,
                    &client,
                    embedder.as_ref(),
                )
                .await
            {
                Ok(mut res) => {
                    let mut rerank_engine = Value::Null;
                    if payload.rerank
                        && let Ok((hits, eng)) = deeptutor_rag::rerank::rerank_hits(
                            &payload.query,
                            res.hits.clone(),
                            payload.top_k,
                            &client,
                            rerank_profile.as_ref(),
                        )
                        .await
                    {
                        res.hits = hits;
                        rerank_engine = Value::String(eng.to_string());
                    }
                    let mut val = serde_json::to_value(res).unwrap_or_else(|_| json!({}));
                    if let Some(obj) = val.as_object_mut() {
                        obj.insert("rerank_engine".into(), rerank_engine);
                    }
                    Json(val).into_response()
                }
                Err(deeptutor_rag::RagError::InvalidInput(msg)) => {
                    err_resp(StatusCode::BAD_REQUEST, msg)
                }
                Err(e) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
            }
        }
    }
}
