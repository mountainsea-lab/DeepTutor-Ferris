//! Phase 3.5 native Co-Writer Document CRUD & pure-Rust DOCX Import/Export handlers,
//! matching `deeptutor/api/routers/co_writer.py` & `deeptutor/co_writer/storage.py`.
//!
//! Routes handled natively (7 routes):
//! - `GET /api/documents`
//! - `POST /api/documents`
//! - `GET /api/documents/{doc_id}`
//! - `PUT /api/documents/{doc_id}` (optimistic `expected_revision` CAS -> HTTP 409)
//! - `DELETE /api/documents/{doc_id}` (promotes child pages cleanly)
//! - `POST /api/documents/export/docx` (pure-Rust `deeptutor-docs` DOCX generator)
//! - `POST /api/documents/import/docx` (pure-Rust `deeptutor-docs` DOCX extractor)

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::Multipart;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

const MAX_DOC_CHARS: usize = 600_000;
const MAX_DOCX_UPLOAD_BYTES: usize = 20 * 1024 * 1024;
const DOCX_MIME: &str = "application/vnd.openxmlformats-officedocument.wordprocessingml.document";

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn now_unix_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn is_valid_doc_id(doc_id: &str) -> bool {
    let len = doc_id.len();
    (8..=32).contains(&len)
        && doc_id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoWriterDocument {
    pub id: String,
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub blocks: Option<Vec<Value>>,
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    #[serde(default)]
    pub revision: u64,
    #[serde(default)]
    pub parent_id: Option<String>,
    #[serde(default)]
    pub icon: String,
    #[serde(default)]
    pub cover: String,
    #[serde(default)]
    pub pinned: bool,
    #[serde(default)]
    pub applied_suggestion_ids: Vec<String>,
    #[serde(default = "now_unix_secs")]
    pub created_at: f64,
    #[serde(default = "now_unix_secs")]
    pub updated_at: f64,
}

fn default_schema_version() -> u32 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CoWriterDocumentSummary {
    pub id: String,
    pub title: String,
    pub created_at: f64,
    pub updated_at: f64,
    pub preview: String,
    pub parent_id: Option<String>,
    pub icon: String,
    pub cover: String,
    pub pinned: bool,
    pub revision: u64,
}

fn docs_root(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .co_writer_dir_for_user(&user.id, user.is_admin())
        .join("documents")
}

fn doc_dir(root: &Path, doc_id: &str) -> PathBuf {
    root.join(format!("doc_{doc_id}"))
}

fn manifest_path(root: &Path, doc_id: &str) -> PathBuf {
    doc_dir(root, doc_id).join("manifest.json")
}

fn load_doc(root: &Path, doc_id: &str) -> Option<CoWriterDocument> {
    if !is_valid_doc_id(doc_id) {
        return None;
    }
    let path = manifest_path(root, doc_id);
    let raw = fs::read_to_string(path).ok()?;
    serde_json::from_str(&raw).ok()
}

fn save_doc(root: &Path, doc: &CoWriterDocument) -> Result<(), String> {
    let dir = doc_dir(root, &doc.id);
    fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let path = dir.join("manifest.json");
    let serialized = serde_json::to_string_pretty(doc).map_err(|e| e.to_string())?;
    let tmp = path.with_extension(format!("json.tmp.{}", uuid::Uuid::new_v4().simple()));
    fs::write(&tmp, serialized).map_err(|e| e.to_string())?;
    if let Err(e) = fs::rename(&tmp, &path) {
        let _ = fs::remove_file(&tmp);
        return Err(e.to_string());
    }
    Ok(())
}

fn derive_title(content: &str, fallback: &str) -> String {
    for raw in content.lines() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('#') {
            let stripped = line.trim_start_matches('#').trim();
            if !stripped.is_empty() {
                return stripped.chars().take(120).collect();
            }
        }
        return line.chars().take(120).collect();
    }
    fallback.to_string()
}

fn build_preview(content: &str, title: &str) -> String {
    let mut lines = Vec::new();
    let mut fenced = false;
    for raw in content.lines() {
        let trimmed = raw.trim();
        if trimmed.starts_with("```") || trimmed.starts_with("~~~") {
            fenced = !fenced;
            continue;
        }
        if fenced || trimmed.is_empty() {
            continue;
        }
        let cleaned = trimmed
            .trim_start_matches('#')
            .trim_start_matches('>')
            .trim_start_matches("- ")
            .trim_start_matches("* ")
            .replace("**", "")
            .replace("__", "")
            .replace('`', "")
            .trim()
            .to_string();
        if !cleaned.is_empty() {
            lines.push(cleaned);
        }
    }
    if let Some(first) = lines.first()
        && !title.is_empty()
        && first.eq_ignore_ascii_case(title.trim())
    {
        lines.remove(0);
    }
    let joined = lines.join("  ");
    if joined.chars().count() <= 160 {
        joined
    } else {
        let mut s: String = joined.chars().take(160).collect();
        s = s.trim_end().to_string();
        s.push('…');
        s
    }
}

fn list_all_docs(root: &Path) -> Vec<CoWriterDocument> {
    let Ok(rd) = fs::read_dir(root) else {
        return Vec::new();
    };
    let mut docs = Vec::new();
    for entry in rd.flatten() {
        if !entry.path().is_dir() {
            continue;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        if let Some(id) = name.strip_prefix("doc_")
            && let Some(doc) = load_doc(root, id)
        {
            docs.push(doc);
        }
    }
    docs
}

pub async fn list_documents_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let root = docs_root(&paths, &user);
    let res = tokio::task::spawn_blocking(move || {
        let mut summaries: Vec<CoWriterDocumentSummary> = list_all_docs(&root)
            .into_iter()
            .map(|doc| {
                let title = if doc.title.is_empty() {
                    derive_title(&doc.content, "Untitled draft")
                } else {
                    doc.title.clone()
                };
                CoWriterDocumentSummary {
                    id: doc.id,
                    preview: build_preview(&doc.content, &title),
                    title,
                    created_at: doc.created_at,
                    updated_at: doc.updated_at,
                    parent_id: doc.parent_id,
                    icon: doc.icon,
                    cover: doc.cover,
                    pinned: doc.pinned,
                    revision: doc.revision,
                }
            })
            .collect();
        summaries.sort_by(|a, b| b.updated_at.total_cmp(&a.updated_at));
        summaries
    })
    .await;
    match res {
        Ok(documents) => Json(json!({ "documents": documents })).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateDocumentPayload {
    pub title: Option<String>,
    #[serde(default)]
    pub content: String,
    pub blocks: Option<Vec<Value>>,
    pub parent_id: Option<String>,
}

pub async fn create_document_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CreateDocumentPayload,
) -> Response {
    if payload.content.chars().count() > MAX_DOC_CHARS {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Document content exceeds max length",
        );
    }
    let root = docs_root(&paths, &user);
    let res = tokio::task::spawn_blocking(move || -> Result<CoWriterDocument, Response> {
        if let Some(ref pid) = payload.parent_id
            && !pid.is_empty()
            && load_doc(&root, pid).is_none()
        {
            return Err(err_resp(
                StatusCode::BAD_REQUEST,
                "Parent page does not exist",
            ));
        }
        let mut doc_id = uuid::Uuid::new_v4().simple().to_string()[..12].to_string();
        while manifest_path(&root, &doc_id).is_file() {
            doc_id = uuid::Uuid::new_v4().simple().to_string()[..12].to_string();
        }
        let now = now_unix_secs();
        let resolved_title = payload
            .title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| derive_title(&payload.content, "Untitled draft"));
        let doc = CoWriterDocument {
            id: doc_id,
            title: resolved_title,
            content: payload.content,
            blocks: payload.blocks,
            schema_version: 1,
            revision: 0,
            parent_id: payload.parent_id.filter(|s| !s.is_empty()),
            icon: String::new(),
            cover: String::new(),
            pinned: false,
            applied_suggestion_ids: Vec::new(),
            created_at: now,
            updated_at: now,
        };
        save_doc(&root, &doc).map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(doc)
    })
    .await;

    match res {
        Ok(Ok(doc)) => Json(doc).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn get_document_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
) -> Response {
    if !is_valid_doc_id(&doc_id) {
        return err_resp(StatusCode::NOT_FOUND, "Document not found");
    }
    let root = docs_root(&paths, &user);
    let res = tokio::task::spawn_blocking(move || load_doc(&root, &doc_id)).await;
    match res {
        Ok(Some(doc)) => Json(doc).into_response(),
        Ok(None) => err_resp(StatusCode::NOT_FOUND, "Document not found"),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn update_document_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
    patch: Map<String, Value>,
) -> Response {
    if !is_valid_doc_id(&doc_id) {
        return err_resp(StatusCode::NOT_FOUND, "Document not found");
    }
    let root = docs_root(&paths, &user);
    let res = tokio::task::spawn_blocking(move || -> Result<CoWriterDocument, Response> {
        let mut doc = load_doc(&root, &doc_id)
            .ok_or_else(|| err_resp(StatusCode::NOT_FOUND, "Document not found"))?;

        let expected_revision = patch.get("expected_revision").and_then(Value::as_u64);
        if let Some(exp) = expected_revision
            && doc.revision != exp
        {
            return Err(err_resp(
                StatusCode::CONFLICT,
                "This page changed elsewhere. Reload before saving.",
            ));
        }

        let has_blocks_update = patch.get("blocks").is_some_and(|v| !v.is_null());
        let has_content_update = patch.get("content").is_some_and(Value::is_string);
        if (has_blocks_update || (doc.blocks.is_some() && has_content_update))
            && expected_revision.is_none()
        {
            return Err(err_resp(
                StatusCode::CONFLICT,
                "Block pages require expected_revision.",
            ));
        }
        if doc.blocks.is_some() && has_content_update && !has_blocks_update {
            return Err(err_resp(
                StatusCode::CONFLICT,
                "Edit this page through its block editor.",
            ));
        }

        if let Some(blocks_val) = patch.get("blocks")
            && let Some(arr) = blocks_val.as_array()
        {
            doc.blocks = Some(arr.clone());
        }
        if let Some(content) = patch.get("content").and_then(Value::as_str) {
            if content.chars().count() > MAX_DOC_CHARS {
                return Err(err_resp(
                    StatusCode::BAD_REQUEST,
                    "Document content exceeds max length",
                ));
            }
            doc.content = content.to_string();
            if !patch.contains_key("title")
                && (doc.title.is_empty() || doc.title == "Untitled draft")
            {
                doc.title = derive_title(&doc.content, "Untitled draft");
            }
        }
        if let Some(title) = patch.get("title").and_then(Value::as_str) {
            let trimmed = title.trim();
            doc.title = if trimmed.is_empty() {
                derive_title(&doc.content, "Untitled draft")
            } else {
                trimmed.to_string()
            };
        }
        if let Some(parent_val) = patch.get("parent_id") {
            let next_parent = parent_val
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let mut cursor = next_parent.clone();
            let mut seen = HashSet::from([doc_id.clone()]);
            while let Some(cid) = cursor {
                if !seen.insert(cid.clone()) {
                    return Err(err_resp(
                        StatusCode::BAD_REQUEST,
                        "Pages cannot contain themselves",
                    ));
                }
                let Some(anc) = load_doc(&root, &cid) else {
                    return Err(err_resp(
                        StatusCode::BAD_REQUEST,
                        "Parent page does not exist",
                    ));
                };
                cursor = anc.parent_id;
            }
            doc.parent_id = next_parent;
        }
        if let Some(icon) = patch.get("icon").and_then(Value::as_str) {
            doc.icon = icon.chars().take(100).collect();
        }
        if let Some(cover) = patch.get("cover").and_then(Value::as_str) {
            doc.cover = cover.chars().take(2000).collect();
        }
        if let Some(pinned) = patch.get("pinned").and_then(Value::as_bool) {
            doc.pinned = pinned;
        }

        doc.revision += 1;
        doc.updated_at = now_unix_secs();
        save_doc(&root, &doc).map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(doc)
    })
    .await;

    match res {
        Ok(Ok(doc)) => Json(doc).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn delete_document_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
) -> Response {
    if !is_valid_doc_id(&doc_id) {
        return err_resp(StatusCode::NOT_FOUND, "Document not found");
    }
    let root = docs_root(&paths, &user);
    let res = tokio::task::spawn_blocking(move || -> Result<bool, Response> {
        let Some(doc) = load_doc(&root, &doc_id) else {
            return Err(err_resp(StatusCode::NOT_FOUND, "Document not found"));
        };
        // Promote child pages to deleted page's parent_id
        for mut child in list_all_docs(&root) {
            if child.parent_id.as_deref() == Some(doc_id.as_str()) {
                child.parent_id = doc.parent_id.clone();
                child.revision += 1;
                save_doc(&root, &child)
                    .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e))?;
            }
        }
        fs::remove_dir_all(doc_dir(&root, &doc_id))
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(true)
    })
    .await;

    match res {
        Ok(Ok(deleted)) => Json(json!({ "deleted": deleted })).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct ExportDocxPayload {
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub content: String,
}

fn sanitize_docx_filename(title: &str) -> String {
    let raw = title.trim();
    let base = if raw.is_empty() { "co-writer" } else { raw };
    let mut safe: String = base
        .chars()
        .map(|c| {
            if matches!(c, '\\' | '/' | ':' | '*' | '?' | '"' | '<' | '>' | '|') || c.is_control() {
                '-'
            } else {
                c
            }
        })
        .collect();
    safe = safe
        .trim_matches(|c| c == ' ' || c == '.')
        .chars()
        .take(80)
        .collect();
    if safe.is_empty() {
        safe = "co-writer".to_string();
    }
    if !safe.to_ascii_lowercase().ends_with(".docx") {
        safe.push_str(".docx");
    }
    safe
}

fn rfc5987_content_disposition(filename: &str) -> String {
    let mut ascii: String = filename
        .chars()
        .filter(|c| c.is_ascii() && !c.is_control() && *c != '"')
        .collect();
    ascii = ascii.trim_matches(|c| c == ' ' || c == '.').to_string();
    if !ascii.to_ascii_lowercase().ends_with(".docx") {
        ascii = if ascii.is_empty() {
            "co-writer.docx".to_string()
        } else {
            format!("{ascii}.docx")
        };
    }
    let mut encoded = String::with_capacity(filename.len() * 3);
    for b in filename.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(*b, b'-' | b'_' | b'.' | b'~') {
            encoded.push(*b as char);
        } else {
            encoded.push_str(&format!("%{b:02X}"));
        }
    }
    format!("attachment; filename=\"{ascii}\"; filename*=UTF-8''{encoded}")
}

pub async fn export_docx_handler(payload: ExportDocxPayload) -> Response {
    if payload.content.chars().count() > MAX_DOC_CHARS {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Document content exceeds max length",
        );
    }
    let title = payload.title.clone();
    let content = payload.content;
    let title_for_gen = if title.trim().is_empty() {
        None
    } else {
        Some(title.clone())
    };
    let res = tokio::task::spawn_blocking(move || {
        deeptutor_docs::office::markdown_to_docx_bytes(&content, title_for_gen.as_deref())
    })
    .await;

    match res {
        Ok(Ok(bytes)) => {
            let filename = sanitize_docx_filename(&title);
            let cd = rfc5987_content_disposition(&filename);
            let mut resp = Response::new(axum::body::Body::from(bytes));
            *resp.status_mut() = StatusCode::OK;
            resp.headers_mut()
                .insert(header::CONTENT_TYPE, HeaderValue::from_static(DOCX_MIME));
            if let Ok(val) = HeaderValue::from_str(&cd) {
                resp.headers_mut().insert(header::CONTENT_DISPOSITION, val);
            }
            resp
        }
        Ok(Err(e)) => err_resp(StatusCode::BAD_REQUEST, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn import_docx_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    mut multipart: Multipart,
) -> Response {
    let mut file_name = String::new();
    let mut file_bytes: Vec<u8> = Vec::new();
    while let Ok(Some(field)) = multipart.next_field().await {
        if field.name() == Some("file") || file_bytes.is_empty() {
            if let Some(fname) = field.file_name() {
                file_name = fname.trim().to_string();
            }
            match field.bytes().await {
                Ok(b) => {
                    if b.len() > MAX_DOCX_UPLOAD_BYTES {
                        return err_resp(
                            StatusCode::BAD_REQUEST,
                            format!("{file_name} exceeds the 20 MB limit."),
                        );
                    }
                    file_bytes = b.to_vec();
                    break;
                }
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, format!("Upload error: {e}")),
            }
        }
    }

    if file_name.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "The upload has no filename.");
    }
    let lower = file_name.to_ascii_lowercase();
    if lower.ends_with(".doc") {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Legacy .doc files are not supported yet. Please save the document as .docx and try again.",
        );
    }
    if !lower.ends_with(".docx") {
        return err_resp(StatusCode::BAD_REQUEST, "Only .docx files can be imported.");
    }
    if file_bytes.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, format!("{file_name} is empty."));
    }

    let root = docs_root(&paths, &user);
    let fname_clone = file_name.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<CoWriterDocument, Response> {
        let extracted = deeptutor_docs::office::extract_docx_bytes(&file_bytes)
            .map_err(|e| err_resp(StatusCode::BAD_REQUEST, e.to_string()))?;
        let stem = Path::new(&fname_clone)
            .file_stem()
            .and_then(|s| s.to_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.chars().take(120).collect::<String>())
            .unwrap_or_else(|| derive_title(&extracted.text, "Untitled draft"));
        let mut doc_id = uuid::Uuid::new_v4().simple().to_string()[..12].to_string();
        while manifest_path(&root, &doc_id).is_file() {
            doc_id = uuid::Uuid::new_v4().simple().to_string()[..12].to_string();
        }
        let now = now_unix_secs();
        let doc = CoWriterDocument {
            id: doc_id,
            title: stem,
            content: extracted.text,
            blocks: None,
            schema_version: 1,
            revision: 0,
            parent_id: None,
            icon: String::new(),
            cover: String::new(),
            pinned: false,
            applied_suggestion_ids: Vec::new(),
            created_at: now,
            updated_at: now,
        };
        save_doc(&root, &doc).map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(doc)
    })
    .await;

    match res {
        Ok(Ok(doc)) => Json(doc).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}
