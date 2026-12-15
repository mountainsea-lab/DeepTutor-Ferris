//! Phase 5C complete Book Studio native Rust HTTP routes (all 41 HTTP routes under `/api/books/*`).
//!
//! Preserves 1:1 on-disk layout with `deeptutor/book/storage.py`:
//! `<workspace_root>/user/workspace/book/book_{book_id}/`:
//! - `manifest.json`
//! - `inputs.json`
//! - `spine.json`
//! - `progress.json`
//! - `learning_captures.json`
//! - `edits.json`
//! - `log.md`
//! - `pages/{page_id}.json`

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const VALID_BLOCK_TYPES: &[&str] = &[
    "animation",
    "callout",
    "code",
    "concept_graph",
    "deep_dive",
    "diagnostic",
    "error_diagnosis",
    "figure",
    "flash_cards",
    "interactive",
    "module_test",
    "pretest",
    "progress_dashboard",
    "quiz",
    "retrieval_practice",
    "section",
    "text",
    "timeline",
    "user_note",
];

const PLANNER_DEFAULT_BLOCKS: &[&str] = &[
    "text",
    "callout",
    "figure",
    "code",
    "quiz",
    "flash_cards",
    "timeline",
];

const VALID_CONTENT_TYPES: &[&str] = &[
    "theory",
    "derivation",
    "history",
    "practice",
    "concept",
    "overview",
];

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn now_ts() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn new_id(prefix: &str) -> String {
    format!("{prefix}_{}", &Uuid::new_v4().simple().to_string()[..10])
}

fn safe_id(raw: &str) -> bool {
    let s = raw.trim();
    !s.is_empty()
        && s.len() <= 80
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn book_root(book_dir: &Path, book_id: &str) -> Result<PathBuf, (StatusCode, String)> {
    if !safe_id(book_id) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("Invalid book id: {book_id}"),
        ));
    }
    Ok(book_dir.join(format!("book_{book_id}")))
}

fn atomic_write_json(path: &Path, val: &Value) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let text = serde_json::to_string_pretty(val).map_err(|e| e.to_string())?;
    let tmp = path.with_extension(format!("json.tmp.{}", Uuid::new_v4().simple()));
    fs::write(&tmp, text.as_bytes()).map_err(|e| e.to_string())?;
    fs::rename(&tmp, path).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        e.to_string()
    })
}

fn append_log(broot: &Path, line: &str) {
    let _ = fs::create_dir_all(broot);
    let path = broot.join("log.md");
    let mut existing = fs::read_to_string(&path).unwrap_or_default();
    existing.push_str(&format!("- [{}] {line}\n", now_ts() as u64));
    let _ = fs::write(&path, existing);
}

fn read_json(path: &Path) -> Option<Value> {
    fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
}

fn load_book_manifest(
    book_dir: &Path,
    book_id: &str,
) -> Result<(PathBuf, Value), (StatusCode, String)> {
    let broot = book_root(book_dir, book_id)?;
    let manifest = read_json(&broot.join("manifest.json"))
        .ok_or_else(|| (StatusCode::NOT_FOUND, "Book not found".to_string()))?;
    Ok((broot, manifest))
}

fn list_book_pages(broot: &Path) -> Vec<Value> {
    let pages_dir = broot.join("pages");
    let mut pages = Vec::new();
    if let Ok(entries) = fs::read_dir(&pages_dir) {
        for ent in entries.flatten() {
            if ent.path().extension().and_then(|e| e.to_str()) == Some("json")
                && let Some(p) = read_json(&ent.path())
            {
                pages.push(p);
            }
        }
    }
    pages.sort_by_key(|p| {
        (
            p["order"].as_i64().unwrap_or(0),
            p["id"].as_str().unwrap_or("").to_string(),
        )
    });
    pages
}

fn load_page_file(broot: &Path, page_id: &str) -> Result<Value, (StatusCode, String)> {
    if !safe_id(page_id) {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("Invalid page id: {page_id}"),
        ));
    }
    read_json(&broot.join("pages").join(format!("{page_id}.json")))
        .ok_or_else(|| (StatusCode::NOT_FOUND, "Page not found".to_string()))
}

fn save_page_file(broot: &Path, page: &Value) -> Result<(), (StatusCode, String)> {
    let pid = page["id"]
        .as_str()
        .filter(|s| safe_id(s))
        .ok_or_else(|| (StatusCode::BAD_REQUEST, "Invalid page id".to_string()))?;
    atomic_write_json(&broot.join("pages").join(format!("{pid}.json")), page)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))
}

fn load_progress(broot: &Path, book_id: &str) -> Value {
    read_json(&broot.join("progress.json")).unwrap_or_else(|| {
        json!({
            "book_id": book_id,
            "visited_page_ids": [],
            "last_page_id": Value::Null,
            "bookmarks": [],
            "quiz_attempts": [],
            "updated_at": now_ts(),
        })
    })
}

fn save_progress(broot: &Path, progress: &Value) -> Result<(), (StatusCode, String)> {
    atomic_write_json(&broot.join("progress.json"), progress)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))
}

fn claim_revision(
    broot: &Path,
    manifest: &mut Value,
    expected_revision: Option<i64>,
    strict: bool,
    action: &str,
) -> Result<i64, (StatusCode, String)> {
    let current = manifest["revision"].as_i64().unwrap_or(1).max(1);
    if let Some(exp) = expected_revision
        && strict
        && exp != current
    {
        return Err((
            StatusCode::CONFLICT,
            format!("Book revision conflict: expected {exp}, actual {current}"),
        ));
    }
    let next = current + 1;
    if let Some(obj) = manifest.as_object_mut() {
        obj.insert("revision".to_string(), json!(next));
        obj.insert("updated_at".to_string(), json!(now_ts()));
    }
    atomic_write_json(&broot.join("manifest.json"), manifest)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    append_log(broot, &format!("{action} -> rev {next}"));
    Ok(next)
}

fn generation_summary(manifest: &Value, pages: &[Value]) -> Value {
    let total = pages.len();
    let ready = pages.iter().filter(|p| p["status"] == "ready").count();
    let pending = pages.iter().filter(|p| p["status"] == "pending").count();
    let status = manifest["status"].as_str().unwrap_or("draft");
    json!({
        "status": status,
        "working": status == "compiling",
        "paused": status == "paused",
        "interrupted": false,
        "started_at": manifest["updated_at"],
        "total_pages": total,
        "ready_pages": ready,
        "pending_pages": pending,
    })
}

fn reading_summary(progress: &Value, pages: &[Value]) -> Value {
    let visited = progress["visited_page_ids"]
        .as_array()
        .map(|a| a.len())
        .unwrap_or(0);
    let total = pages.len();
    json!({
        "visited_count": visited,
        "total_pages": total,
        "last_page_id": progress["last_page_id"],
        "bookmark_count": progress["bookmarks"].as_array().map(|a| a.len()).unwrap_or(0),
    })
}

fn synthesize_blocks_for_page(
    title: &str,
    content_type: &str,
    objectives: &[String],
) -> Vec<Value> {
    let obj_bullets = if objectives.is_empty() {
        format!("- Understand the foundations of {title}\n- Apply {title} to concrete examples")
    } else {
        objectives
            .iter()
            .map(|o| format!("- {o}"))
            .collect::<Vec<_>>()
            .join("\n")
    };
    vec![
        json!({
            "id": new_id("blk"),
            "type": "text",
            "title": format!("Core Exposition: {title}"),
            "body": format!("## {title}\n\nThis section develops **{title}** ({content_type} track).\n\n### Learning Objectives\n{obj_bullets}\n"),
            "status": "ready",
            "params": {},
            "data": {},
        }),
        json!({
            "id": new_id("blk"),
            "type": "callout",
            "title": "Key Takeaway",
            "body": format!("Focus on how {title} connects core definitions with worked applications."),
            "status": "ready",
            "params": { "variant": "tip" },
            "data": {},
        }),
        json!({
            "id": new_id("blk"),
            "type": "quiz",
            "title": format!("Quick Check: {title}"),
            "body": "",
            "status": "ready",
            "params": {},
            "data": {
                "question": format!("Which statement best captures the main role of {title}?"),
                "question_type": "single_choice",
                "options": {
                    "A": format!("It provides a structured framework for {title}."),
                    "B": "It is unrelated to the chapter objectives."
                },
                "correct_answer": "A",
                "explanation": format!("Choice A directly aligns with the learning objectives of {title}."),
            },
        }),
    ]
}

// ── 1. Health / Metadata / List (4 routes) ───────────────────────────────

pub async fn book_health_check_handler() -> Response {
    Json(json!({ "status": "healthy", "service": "book" })).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct EstimateBasisQuery {
    pub depth: Option<String>,
}

pub async fn book_estimate_basis_handler(query: EstimateBasisQuery) -> Response {
    let depth = query
        .depth
        .as_deref()
        .filter(|d| matches!(*d, "brief" | "standard" | "deep"))
        .unwrap_or("standard");
    let scale = match depth {
        "brief" => 0.5,
        "deep" => 1.6,
        _ => 1.0,
    };
    let basis = json!({
        "theory": { "target_words": (2800.0 * scale) as i64, "estimated_seconds": (25.0 * scale) as i64, "blocks": 4 },
        "derivation": { "target_words": (3200.0 * scale) as i64, "estimated_seconds": (30.0 * scale) as i64, "blocks": 4 },
        "history": { "target_words": (2400.0 * scale) as i64, "estimated_seconds": (20.0 * scale) as i64, "blocks": 3 },
        "practice": { "target_words": (2000.0 * scale) as i64, "estimated_seconds": (20.0 * scale) as i64, "blocks": 3 },
        "concept": { "target_words": (2600.0 * scale) as i64, "estimated_seconds": (22.0 * scale) as i64, "blocks": 4 },
        "overview": { "target_words": (1200.0 * scale) as i64, "estimated_seconds": (12.0 * scale) as i64, "blocks": 2 },
    });
    Json(json!({ "depth": depth, "basis": basis })).into_response()
}

pub async fn book_block_types_handler() -> Response {
    let items: Vec<Value> = VALID_BLOCK_TYPES
        .iter()
        .map(|bt| {
            json!({
                "value": bt,
                "planner_default": PLANNER_DEFAULT_BLOCKS.contains(bt),
            })
        })
        .collect();
    Json(json!({ "block_types": items })).into_response()
}

pub async fn book_list_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Vec<Value> {
        let mut books = Vec::new();
        if let Ok(entries) = fs::read_dir(&book_dir) {
            for ent in entries.flatten() {
                let name = ent.file_name().to_string_lossy().to_string();
                if ent.path().is_dir()
                    && let Some(bid) = name.strip_prefix("book_")
                    && safe_id(bid)
                    && let Some(mut manifest) = read_json(&ent.path().join("manifest.json"))
                {
                    let pages = list_book_pages(&ent.path());
                    let prog = load_progress(&ent.path(), bid);
                    let r_sum = reading_summary(&prog, &pages);
                    let g_sum = generation_summary(&manifest, &pages);
                    if let Some(obj) = manifest.as_object_mut() {
                        obj.insert("reading".to_string(), r_sum);
                        obj.insert("generation".to_string(), g_sum);
                    }
                    books.push(manifest);
                }
            }
        }
        books.sort_by(|a, b| {
            b["updated_at"]
                .as_f64()
                .unwrap_or(0.0)
                .total_cmp(&a["updated_at"].as_f64().unwrap_or(0.0))
        });
        books
    })
    .await;

    match res {
        Ok(books) => Json(json!({ "books": books, "can_create": true })).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 2. Create / Read / Delete / Spine / Page (5 routes) ──────────────────

#[derive(Debug, Default, Deserialize)]
pub struct CreateBookPayload {
    #[serde(default)]
    pub user_intent: String,
    #[serde(default)]
    pub language: Option<String>,
    #[serde(default)]
    pub depth: Option<String>,
    #[serde(default)]
    pub knowledge_bases: Vec<String>,
    #[serde(default)]
    pub source_refs: Vec<Value>,
}

/// Shared synchronous create routine used by both HTTP `POST /api/books` and `WS /ws/books`.
pub fn create_book_sync(
    book_dir: &Path,
    payload: CreateBookPayload,
) -> Result<Value, (StatusCode, String)> {
    let intent = payload.user_intent.trim().to_string();
    if intent.is_empty() {
        return Err((
            StatusCode::BAD_REQUEST,
            "user_intent is required".to_string(),
        ));
    }
    let book_id = new_id("bk");
    let broot = book_root(book_dir, &book_id)?;
    fs::create_dir_all(broot.join("pages"))
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let now = now_ts();
    let title: String = intent.chars().take(72).collect();
    let depth = payload
        .depth
        .as_deref()
        .filter(|d| matches!(*d, "brief" | "standard" | "deep"))
        .unwrap_or("standard")
        .to_string();
    let language = payload
        .language
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("en")
        .to_string();
    let proposal = json!({
        "title": title,
        "description": format!("Interactive study guide tailored to: {intent}"),
        "scope": intent,
        "target_level": "intermediate",
        "estimated_chapters": 3,
        "rationale": "Structured progression from foundations to derivations and practice.",
    });
    let manifest = json!({
        "id": book_id,
        "title": title,
        "description": proposal["description"],
        "status": "draft",
        "depth": depth,
        "language": language,
        "revision": 1,
        "proposal": proposal,
        "knowledge_bases": payload.knowledge_bases,
        "sources": payload.source_refs,
        "page_chat_sessions": {},
        "stale_page_ids": [],
        "kb_fingerprints": {},
        "created_at": now,
        "updated_at": now,
    });
    let inputs = json!({
        "user_intent": intent,
        "language": language,
        "knowledge_bases": payload.knowledge_bases,
        "source_refs": payload.source_refs,
        "captured_at": now,
    });
    atomic_write_json(&broot.join("manifest.json"), &manifest)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    atomic_write_json(&broot.join("inputs.json"), &inputs)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let progress = load_progress(&broot, &book_id);
    save_progress(&broot, &progress)?;
    append_log(&broot, "book created (draft)");
    Ok(json!({ "book": manifest, "proposal": proposal }))
}

pub async fn book_create_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CreateBookPayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || create_book_sync(&book_dir, payload)).await;
    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct GetBookQuery {
    #[serde(default = "default_true")]
    pub include_blocks: bool,
}

fn default_true() -> bool {
    true
}

pub async fn book_get_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    query: GetBookQuery,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, manifest) = load_book_manifest(&book_dir, &book_id)?;
        let spine = read_json(&broot.join("spine.json")).unwrap_or(Value::Null);
        let raw_pages = list_book_pages(&broot);
        let progress = load_progress(&broot, &book_id);
        let gen_summary = generation_summary(&manifest, &raw_pages);
        let pages: Vec<Value> = if query.include_blocks {
            raw_pages
        } else {
            raw_pages
                .into_iter()
                .map(|mut p| {
                    let count = p["blocks"].as_array().map(|a| a.len()).unwrap_or(0);
                    if let Some(obj) = p.as_object_mut() {
                        obj.insert("block_count".to_string(), json!(count));
                        obj.insert("blocks".to_string(), json!([]));
                    }
                    p
                })
                .collect()
        };
        Ok(json!({
            "book": manifest,
            "spine": spine,
            "pages": pages,
            "progress": progress,
            "generation": gen_summary,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn book_get_spine_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, _) = load_book_manifest(&book_dir, &book_id)?;
        let spine = read_json(&broot.join("spine.json"))
            .ok_or_else(|| (StatusCode::NOT_FOUND, "Spine not found".to_string()))?;
        Ok(json!({ "spine": spine }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn book_get_page_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    page_id: String,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, manifest) = load_book_manifest(&book_dir, &book_id)?;
        let page = load_page_file(&broot, &page_id)?;
        let pages = list_book_pages(&broot);
        let gen_summary = generation_summary(&manifest, &pages);
        Ok(json!({
            "page": page,
            "generation": {
                "working": gen_summary["working"],
                "interrupted": gen_summary["interrupted"],
                "started_at": gen_summary["started_at"],
            }
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn book_delete_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let bid_q = book_id.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<bool, (StatusCode, String)> {
        let broot = book_root(&book_dir, &bid_q)?;
        if !broot.is_dir() {
            return Ok(false);
        }
        fs::remove_dir_all(&broot)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(true)
    })
    .await;

    match res {
        Ok(Ok(true)) => Json(json!({ "deleted": true, "book_id": book_id })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Book not found"),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 3. Learning Captures CRUD (3 routes) ─────────────────────────────────

#[derive(Debug, Default, Deserialize)]
pub struct ListCapturesQuery {
    pub status: Option<String>,
}

fn load_captures(broot: &Path) -> Vec<Value> {
    read_json(&broot.join("learning_captures.json"))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default()
}

pub async fn book_list_captures_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    query: ListCapturesQuery,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, _) = load_book_manifest(&book_dir, &book_id)?;
        let mut caps = load_captures(&broot);
        if let Some(ref st) = query.status
            && !st.trim().is_empty()
        {
            caps.retain(|c| c["status"].as_str() == Some(st.trim()));
        }
        Ok(json!({ "captures": caps }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateCapturePayload {
    pub page_id: String,
    #[serde(default)]
    pub block_id: String,
    pub source_text: String,
    #[serde(default)]
    pub context_before: String,
    #[serde(default)]
    pub context_after: String,
    #[serde(default)]
    pub source_locator: String,
    #[serde(default)]
    pub user_note: String,
    #[serde(default)]
    pub status: Option<String>,
}

pub async fn book_create_capture_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    payload: CreateCapturePayload,
) -> Response {
    let source_text = payload
        .source_text
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if source_text.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "source_text is required");
    }
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, manifest) = load_book_manifest(&book_dir, &book_id)?;
        let page = load_page_file(&broot, &payload.page_id)?;
        let mut hasher = Sha256::new();
        hasher.update(
            format!(
                "{book_id}|{}|{}|{source_text}",
                payload.page_id, payload.block_id
            )
            .as_bytes(),
        );
        let hash_bytes = hasher.finalize();
        let mut content_hash = String::with_capacity(32);
        for b in &hash_bytes[..16] {
            use std::fmt::Write as _;
            let _ = write!(&mut content_hash, "{b:02x}");
        }
        let mut caps = load_captures(&broot);
        if let Some(dup) = caps
            .iter()
            .find(|c| c["page_id"] == payload.page_id && c["content_hash"] == content_hash)
        {
            return Ok(json!({ "capture": dup }));
        }
        let now = now_ts();
        let cap = json!({
            "id": new_id("cap"),
            "book_id": book_id,
            "page_id": payload.page_id,
            "block_id": payload.block_id,
            "source_text": source_text,
            "context_before": payload.context_before.trim(),
            "context_after": payload.context_after.trim(),
            "source_locator": if payload.source_locator.trim().is_empty() {
                format!("{}:{}", payload.page_id, payload.block_id)
            } else {
                payload.source_locator.trim().to_string()
            },
            "book_title": manifest["title"],
            "chapter_title": page["chapter_title"],
            "user_note": payload.user_note.trim(),
            "content_hash": content_hash,
            "status": payload.status.as_deref().unwrap_or("captured"),
            "version": 1,
            "created_at": now,
            "updated_at": now,
        });
        caps.push(cap.clone());
        atomic_write_json(&broot.join("learning_captures.json"), &Value::Array(caps))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "capture": cap }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct UpdateCapturePayload {
    pub status: Option<String>,
    pub user_note: Option<String>,
    pub rejected_reason: Option<String>,
}

pub async fn book_patch_capture_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    capture_id: String,
    payload: UpdateCapturePayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, _) = load_book_manifest(&book_dir, &book_id)?;
        let mut caps = load_captures(&broot);
        let Some(pos) = caps.iter().position(|c| c["id"] == capture_id) else {
            return Err((
                StatusCode::NOT_FOUND,
                "Learning capture not found".to_string(),
            ));
        };
        if let Some(obj) = caps[pos].as_object_mut() {
            if let Some(st) = payload.status {
                obj.insert("status".to_string(), json!(st));
            }
            if let Some(note) = payload.user_note {
                obj.insert("user_note".to_string(), json!(note));
            }
            if let Some(reason) = payload.rejected_reason {
                obj.insert("rejected_reason".to_string(), json!(reason));
            }
            let ver = obj.get("version").and_then(Value::as_i64).unwrap_or(1) + 1;
            obj.insert("version".to_string(), json!(ver));
            obj.insert("updated_at".to_string(), json!(now_ts()));
        }
        let updated = caps[pos].clone();
        atomic_write_json(&broot.join("learning_captures.json"), &Value::Array(caps))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "capture": updated }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 4. Pipeline Stages: confirm-proposal, confirm-spine, compile-page (3 routes) ─

#[derive(Debug, Deserialize)]
pub struct ConfirmProposalPayload {
    pub book_id: String,
    #[serde(default)]
    pub proposal: Option<Value>,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub fn confirm_proposal_sync(
    book_dir: &Path,
    payload: ConfirmProposalPayload,
) -> Result<Value, (StatusCode, String)> {
    let (broot, mut manifest) = load_book_manifest(book_dir, &payload.book_id)?;
    let rev = claim_revision(
        &broot,
        &mut manifest,
        payload.expected_revision,
        true,
        "confirm_proposal",
    )?;
    if let Some(prop) = payload.proposal {
        if let Some(t) = prop.get("title").and_then(Value::as_str)
            && !t.trim().is_empty()
            && let Some(obj) = manifest.as_object_mut()
        {
            obj.insert("title".to_string(), json!(t.trim()));
        }
        if let Some(obj) = manifest.as_object_mut() {
            obj.insert("proposal".to_string(), prop);
        }
    }
    let title = manifest["title"]
        .as_str()
        .unwrap_or("Study Book")
        .to_string();
    let ch1 = new_id("ch");
    let ch2 = new_id("ch");
    let ch3 = new_id("ch");
    let spine = json!({
        "title": title,
        "chapters": [
            {
                "id": ch1,
                "order": 0,
                "title": format!("Foundations of {title}"),
                "summary": "Core definitions, intuition, and motivation.",
                "content_type": "concept",
                "learning_objectives": [format!("Define the primary concepts of {title}")],
                "page_ids": []
            },
            {
                "id": ch2,
                "order": 1,
                "title": format!("Derivations & Methods in {title}"),
                "summary": "Formal derivations, properties, and worked steps.",
                "content_type": "derivation",
                "learning_objectives": [format!("Work through step-by-step methods in {title}")],
                "page_ids": []
            },
            {
                "id": ch3,
                "order": 2,
                "title": format!("Applied Practice for {title}"),
                "summary": "Synthesis exercises and self-assessment.",
                "content_type": "practice",
                "learning_objectives": [format!("Solve applied problems using {title}")],
                "page_ids": []
            }
        ]
    });
    if let Some(obj) = manifest.as_object_mut() {
        obj.insert("status".to_string(), json!("spine_ready"));
        obj.insert("updated_at".to_string(), json!(now_ts()));
    }
    atomic_write_json(&broot.join("spine.json"), &spine)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    atomic_write_json(&broot.join("manifest.json"), &manifest)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(json!({ "book": manifest, "spine": spine, "book_revision": rev }))
}

pub async fn book_confirm_proposal_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ConfirmProposalPayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || confirm_proposal_sync(&book_dir, payload)).await;
    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct ConfirmSpinePayload {
    pub book_id: String,
    #[serde(default)]
    pub spine: Option<Value>,
    #[serde(default)]
    pub auto_compile: bool,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub fn confirm_spine_sync(
    book_dir: &Path,
    payload: ConfirmSpinePayload,
) -> Result<Value, (StatusCode, String)> {
    let (broot, mut manifest) = load_book_manifest(book_dir, &payload.book_id)?;
    let rev = claim_revision(
        &broot,
        &mut manifest,
        payload.expected_revision,
        true,
        "confirm_spine",
    )?;
    let mut spine = payload
        .spine
        .or_else(|| read_json(&broot.join("spine.json")))
        .ok_or_else(|| (StatusCode::NOT_FOUND, "Spine not found".to_string()))?;

    let mut pages = Vec::new();
    if let Some(chapters) = spine.get_mut("chapters").and_then(Value::as_array_mut) {
        for (idx, ch) in chapters.iter_mut().enumerate() {
            let cid = ch["id"]
                .as_str()
                .filter(|s| safe_id(s))
                .map(str::to_string)
                .unwrap_or_else(|| new_id("ch"));
            let ctitle = ch["title"].as_str().unwrap_or("Chapter").to_string();
            let ctype = ch["content_type"].as_str().unwrap_or("concept").to_string();
            let objs: Vec<String> = ch["learning_objectives"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default();
            let pid = new_id("pg");
            let (status, blocks) = if payload.auto_compile {
                ("ready", synthesize_blocks_for_page(&ctitle, &ctype, &objs))
            } else {
                ("pending", Vec::new())
            };
            let page = json!({
                "id": pid,
                "book_id": payload.book_id,
                "chapter_id": cid,
                "chapter_title": ctitle,
                "order": idx as i64,
                "title": ctitle,
                "content_type": ctype,
                "status": status,
                "parent_page_id": Value::Null,
                "blocks": blocks,
                "updated_at": now_ts(),
            });
            save_page_file(&broot, &page)?;
            if let Some(cobj) = ch.as_object_mut() {
                cobj.insert("id".to_string(), json!(cid));
                cobj.insert("order".to_string(), json!(idx as i64));
                cobj.insert("page_ids".to_string(), json!([pid]));
            }
            pages.push(page);
        }
    }
    atomic_write_json(&broot.join("spine.json"), &spine)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    if let Some(obj) = manifest.as_object_mut() {
        obj.insert(
            "status".to_string(),
            json!(if payload.auto_compile {
                "ready"
            } else {
                "spine_ready"
            }),
        );
    }
    atomic_write_json(&broot.join("manifest.json"), &manifest)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    Ok(json!({ "pages": pages, "book_revision": rev }))
}

pub async fn book_confirm_spine_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ConfirmSpinePayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || confirm_spine_sync(&book_dir, payload)).await;
    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct CompilePagePayload {
    pub book_id: String,
    pub page_id: String,
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub fn compile_page_sync(
    book_dir: &Path,
    payload: CompilePagePayload,
) -> Result<Value, (StatusCode, String)> {
    let (broot, mut manifest) = load_book_manifest(book_dir, &payload.book_id)?;
    if manifest["status"] == "paused" {
        return Err((
            StatusCode::CONFLICT,
            "Book compilation is paused".to_string(),
        ));
    }
    let rev = claim_revision(
        &broot,
        &mut manifest,
        payload.expected_revision,
        false,
        "compile_page",
    )?;
    let mut page = load_page_file(&broot, &payload.page_id)?;
    if payload.force
        || page["status"] != "ready"
        || page["blocks"].as_array().is_none_or(|b| b.is_empty())
    {
        let title = page["title"].as_str().unwrap_or("Page").to_string();
        let ctype = page["content_type"]
            .as_str()
            .unwrap_or("concept")
            .to_string();
        let blocks = synthesize_blocks_for_page(&title, &ctype, &[]);
        if let Some(obj) = page.as_object_mut() {
            obj.insert("blocks".to_string(), Value::Array(blocks));
            obj.insert("status".to_string(), json!("ready"));
            obj.insert("updated_at".to_string(), json!(now_ts()));
        }
        save_page_file(&broot, &page)?;
    }
    let all_ready = list_book_pages(&broot)
        .iter()
        .all(|p| p["status"] == "ready");
    if all_ready && let Some(obj) = manifest.as_object_mut() {
        obj.insert("status".to_string(), json!("ready"));
        let _ = atomic_write_json(&broot.join("manifest.json"), &manifest);
    }
    Ok(json!({ "page": page, "book_revision": rev }))
}

pub async fn book_compile_page_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CompilePagePayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || compile_page_sync(&book_dir, payload)).await;
    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 5. Block Operations (6 routes) ───────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct RegenerateBlockPayload {
    pub book_id: String,
    pub page_id: String,
    pub block_id: String,
    #[serde(default)]
    pub params_override: Option<Value>,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub fn regenerate_block_sync(
    book_dir: &Path,
    payload: RegenerateBlockPayload,
) -> Result<Value, (StatusCode, String)> {
    let (broot, mut manifest) = load_book_manifest(book_dir, &payload.book_id)?;
    let rev = claim_revision(
        &broot,
        &mut manifest,
        payload.expected_revision,
        true,
        "regenerate_block",
    )?;
    let mut page = load_page_file(&broot, &payload.page_id)?;
    let blocks = page
        .get_mut("blocks")
        .and_then(Value::as_array_mut)
        .ok_or_else(|| (StatusCode::NOT_FOUND, "Block not found".to_string()))?;
    let Some(blk) = blocks.iter_mut().find(|b| b["id"] == payload.block_id) else {
        return Err((StatusCode::NOT_FOUND, "Block not found".to_string()));
    };
    if let Some(obj) = blk.as_object_mut() {
        if let Some(ov) = payload.params_override {
            obj.insert("params".to_string(), ov);
        }
        let title = obj
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("Section")
            .to_string();
        obj.insert(
            "body".to_string(),
            json!(format!("Regenerated explanation for {title}.")),
        );
        obj.insert("status".to_string(), json!("ready"));
    }
    let updated = blk.clone();
    save_page_file(&broot, &page)?;
    Ok(json!({ "block": updated, "book_revision": rev }))
}

pub async fn book_regenerate_block_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: RegenerateBlockPayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || regenerate_block_sync(&book_dir, payload)).await;
    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct InsertBlockPayload {
    pub book_id: String,
    pub page_id: String,
    pub block_type: String,
    #[serde(default)]
    pub params: Value,
    #[serde(default)]
    pub position: Option<usize>,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub async fn book_insert_block_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: InsertBlockPayload,
) -> Response {
    if !VALID_BLOCK_TYPES.contains(&payload.block_type.as_str()) {
        return err_resp(
            StatusCode::BAD_REQUEST,
            format!("Unknown block type: {}", payload.block_type),
        );
    }
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &payload.book_id)?;
        let rev = claim_revision(
            &broot,
            &mut manifest,
            payload.expected_revision,
            true,
            "insert_block",
        )?;
        let mut page = load_page_file(&broot, &payload.page_id)?;
        let title = payload
            .params
            .get("title")
            .and_then(Value::as_str)
            .unwrap_or("New Block")
            .to_string();
        let body = payload
            .params
            .get("body")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let blk = json!({
            "id": new_id("blk"),
            "type": payload.block_type,
            "title": title,
            "body": body,
            "status": "ready",
            "params": if payload.params.is_null() { json!({}) } else { payload.params },
            "data": {},
        });
        let blocks = page
            .as_object_mut()
            .expect("page obj")
            .entry("blocks".to_string())
            .or_insert_with(|| json!([]))
            .as_array_mut()
            .expect("blocks arr");
        let idx = payload.position.unwrap_or(blocks.len()).min(blocks.len());
        blocks.insert(idx, blk.clone());
        save_page_file(&broot, &page)?;
        Ok(json!({ "block": blk, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct DeleteBlockPayload {
    pub book_id: String,
    pub page_id: String,
    pub block_id: String,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub async fn book_delete_block_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: DeleteBlockPayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &payload.book_id)?;
        let rev = claim_revision(
            &broot,
            &mut manifest,
            payload.expected_revision,
            true,
            "delete_block",
        )?;
        let mut page = load_page_file(&broot, &payload.page_id)?;
        let blocks = page
            .get_mut("blocks")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| (StatusCode::NOT_FOUND, "Block not found".to_string()))?;
        let before = blocks.len();
        blocks.retain(|b| b["id"] != payload.block_id);
        if blocks.len() == before {
            return Err((StatusCode::NOT_FOUND, "Block not found".to_string()));
        }
        save_page_file(&broot, &page)?;
        Ok(json!({ "ok": true, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct MoveBlockPayload {
    pub book_id: String,
    pub page_id: String,
    pub block_id: String,
    pub new_position: usize,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub async fn book_move_block_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: MoveBlockPayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &payload.book_id)?;
        let rev = claim_revision(
            &broot,
            &mut manifest,
            payload.expected_revision,
            true,
            "move_block",
        )?;
        let mut page = load_page_file(&broot, &payload.page_id)?;
        let blocks = page
            .get_mut("blocks")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| (StatusCode::NOT_FOUND, "Block not found".to_string()))?;
        let Some(pos) = blocks.iter().position(|b| b["id"] == payload.block_id) else {
            return Err((StatusCode::NOT_FOUND, "Block not found".to_string()));
        };
        let item = blocks.remove(pos);
        let dst = payload.new_position.min(blocks.len());
        blocks.insert(dst, item);
        save_page_file(&broot, &page)?;
        Ok(json!({ "ok": true, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct ChangeBlockTypePayload {
    pub book_id: String,
    pub page_id: String,
    pub block_id: String,
    pub new_type: String,
    #[serde(default)]
    pub params_override: Option<Value>,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub async fn book_change_block_type_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ChangeBlockTypePayload,
) -> Response {
    if !VALID_BLOCK_TYPES.contains(&payload.new_type.as_str()) {
        return err_resp(
            StatusCode::BAD_REQUEST,
            format!("Unknown block type: {}", payload.new_type),
        );
    }
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &payload.book_id)?;
        let rev = claim_revision(
            &broot,
            &mut manifest,
            payload.expected_revision,
            true,
            "change_block_type",
        )?;
        let mut page = load_page_file(&broot, &payload.page_id)?;
        let blocks = page
            .get_mut("blocks")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| (StatusCode::NOT_FOUND, "Block not found".to_string()))?;
        let Some(blk) = blocks.iter_mut().find(|b| b["id"] == payload.block_id) else {
            return Err((StatusCode::NOT_FOUND, "Block not found".to_string()));
        };
        if let Some(obj) = blk.as_object_mut() {
            obj.insert("type".to_string(), json!(payload.new_type));
            if let Some(ov) = payload.params_override {
                obj.insert("params".to_string(), ov);
            }
        }
        let updated = blk.clone();
        save_page_file(&broot, &page)?;
        Ok(json!({ "block": updated, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct UpdateBlockPayload {
    pub book_id: String,
    pub page_id: String,
    pub block_id: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub async fn book_update_block_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: UpdateBlockPayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &payload.book_id)?;
        let rev = claim_revision(
            &broot,
            &mut manifest,
            payload.expected_revision,
            true,
            "update_block",
        )?;
        let mut page = load_page_file(&broot, &payload.page_id)?;
        let blocks = page
            .get_mut("blocks")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| (StatusCode::NOT_FOUND, "Block not found".to_string()))?;
        let Some(blk) = blocks.iter_mut().find(|b| b["id"] == payload.block_id) else {
            return Err((StatusCode::NOT_FOUND, "Block not found".to_string()));
        };
        if let Some(obj) = blk.as_object_mut() {
            if let Some(t) = payload.title {
                obj.insert("title".to_string(), json!(t));
            }
            if let Some(b) = payload.body {
                obj.insert("body".to_string(), json!(b));
            }
        }
        let updated = blk.clone();
        save_page_file(&broot, &page)?;
        Ok(json!({ "block": updated, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 6. Chapter CRUD & Reorder (4 routes) ─────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct AddChapterPayload {
    pub title: String,
    #[serde(default)]
    pub position: Option<usize>,
    #[serde(default = "default_concept")]
    pub content_type: String,
    #[serde(default)]
    pub learning_objectives: Vec<String>,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

fn default_concept() -> String {
    "concept".to_string()
}

pub async fn book_add_chapter_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    payload: AddChapterPayload,
) -> Response {
    let title = payload.title.trim().to_string();
    if title.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "title is required");
    }
    if !VALID_CONTENT_TYPES.contains(&payload.content_type.as_str()) {
        return err_resp(
            StatusCode::BAD_REQUEST,
            format!("Unknown content type: {}", payload.content_type),
        );
    }
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &book_id)?;
        let Some(mut spine) = read_json(&broot.join("spine.json")) else {
            return Err((StatusCode::NOT_FOUND, "Book spine not found".to_string()));
        };
        let rev = claim_revision(
            &broot,
            &mut manifest,
            payload.expected_revision,
            true,
            "add_chapter",
        )?;
        let cid = new_id("ch");
        let pid = new_id("pg");
        let chapters = spine
            .as_object_mut()
            .expect("spine obj")
            .entry("chapters".to_string())
            .or_insert_with(|| json!([]))
            .as_array_mut()
            .expect("chapters arr");
        let idx = payload
            .position
            .unwrap_or(chapters.len())
            .min(chapters.len());
        let chapter = json!({
            "id": cid,
            "order": idx as i64,
            "title": title,
            "summary": payload.summary,
            "content_type": payload.content_type,
            "learning_objectives": payload.learning_objectives,
            "page_ids": [pid],
        });
        chapters.insert(idx, chapter.clone());
        for (i, ch) in chapters.iter_mut().enumerate() {
            if let Some(o) = ch.as_object_mut() {
                o.insert("order".to_string(), json!(i as i64));
            }
        }
        let page = json!({
            "id": pid,
            "book_id": book_id,
            "chapter_id": cid,
            "chapter_title": title,
            "order": idx as i64,
            "title": title,
            "content_type": payload.content_type,
            "status": "pending",
            "parent_page_id": Value::Null,
            "blocks": [],
            "updated_at": now_ts(),
        });
        save_page_file(&broot, &page)?;
        atomic_write_json(&broot.join("spine.json"), &spine)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "chapter": chapter, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct UpdateChapterPayload {
    pub title: Option<String>,
    pub summary: Option<String>,
    pub learning_objectives: Option<Vec<String>>,
    pub expected_revision: Option<i64>,
}

pub async fn book_patch_chapter_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    chapter_id: String,
    payload: UpdateChapterPayload,
) -> Response {
    if let Some(ref t) = payload.title
        && t.trim().is_empty()
    {
        return err_resp(StatusCode::BAD_REQUEST, "title cannot be empty");
    }
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &book_id)?;
        let Some(mut spine) = read_json(&broot.join("spine.json")) else {
            return Err((StatusCode::NOT_FOUND, "Book spine not found".to_string()));
        };
        let rev = claim_revision(
            &broot,
            &mut manifest,
            payload.expected_revision,
            true,
            "rename_chapter",
        )?;
        let chapters = spine
            .get_mut("chapters")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| (StatusCode::NOT_FOUND, "Chapter not found".to_string()))?;
        let Some(ch) = chapters.iter_mut().find(|c| c["id"] == chapter_id) else {
            return Err((StatusCode::NOT_FOUND, "Chapter not found".to_string()));
        };
        if let Some(obj) = ch.as_object_mut() {
            if let Some(ref t) = payload.title {
                obj.insert("title".to_string(), json!(t.trim()));
            }
            if let Some(s) = payload.summary {
                obj.insert("summary".to_string(), json!(s));
            }
            if let Some(lo) = payload.learning_objectives {
                obj.insert("learning_objectives".to_string(), json!(lo));
            }
        }
        let updated = ch.clone();
        atomic_write_json(&broot.join("spine.json"), &spine)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        if let Some(ref new_title) = payload.title {
            for mut p in list_book_pages(&broot) {
                if p["chapter_id"] == chapter_id
                    && let Some(pobj) = p.as_object_mut()
                {
                    pobj.insert("chapter_title".to_string(), json!(new_title.trim()));
                    let _ = save_page_file(&broot, &p);
                }
            }
        }
        Ok(json!({ "chapter": updated, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ExpectedRevisionQuery {
    pub expected_revision: Option<i64>,
}

pub async fn book_delete_chapter_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    chapter_id: String,
    query: ExpectedRevisionQuery,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &book_id)?;
        let Some(mut spine) = read_json(&broot.join("spine.json")) else {
            return Err((StatusCode::NOT_FOUND, "Book spine not found".to_string()));
        };
        let rev = claim_revision(
            &broot,
            &mut manifest,
            query.expected_revision,
            true,
            "delete_chapter",
        )?;
        let chapters = spine
            .get_mut("chapters")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| (StatusCode::NOT_FOUND, "Chapter not found".to_string()))?;
        let before = chapters.len();
        chapters.retain(|c| c["id"] != chapter_id);
        if chapters.len() == before {
            return Err((StatusCode::NOT_FOUND, "Chapter not found".to_string()));
        }
        atomic_write_json(&broot.join("spine.json"), &spine)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        for p in list_book_pages(&broot) {
            if p["chapter_id"] == chapter_id
                && let Some(pid) = p["id"].as_str()
            {
                let _ = fs::remove_file(broot.join("pages").join(format!("{pid}.json")));
            }
        }
        Ok(json!({ "ok": true, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct MoveChapterPayload {
    pub new_position: usize,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub async fn book_move_chapter_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    chapter_id: String,
    payload: MoveChapterPayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &book_id)?;
        let Some(mut spine) = read_json(&broot.join("spine.json")) else {
            return Err((StatusCode::NOT_FOUND, "Book spine not found".to_string()));
        };
        let rev = claim_revision(
            &broot,
            &mut manifest,
            payload.expected_revision,
            true,
            "move_chapter",
        )?;
        let chapters = spine
            .get_mut("chapters")
            .and_then(Value::as_array_mut)
            .ok_or_else(|| (StatusCode::NOT_FOUND, "Chapter not found".to_string()))?;
        let Some(pos) = chapters.iter().position(|c| c["id"] == chapter_id) else {
            return Err((StatusCode::NOT_FOUND, "Chapter not found".to_string()));
        };
        let item = chapters.remove(pos);
        let dst = payload.new_position.min(chapters.len());
        chapters.insert(dst, item);
        for (i, ch) in chapters.iter_mut().enumerate() {
            if let Some(o) = ch.as_object_mut() {
                o.insert("order".to_string(), json!(i as i64));
            }
        }
        atomic_write_json(&broot.join("spine.json"), &spine)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "ok": true, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 7. Learning Interactions: deep-dive, quiz-attempt, progress, supplement, page-chat (6 routes)

#[derive(Debug, Deserialize)]
pub struct DeepDivePayload {
    pub book_id: String,
    pub parent_page_id: String,
    pub topic: String,
    #[serde(default)]
    pub block_id: String,
    #[serde(default = "default_concept")]
    pub content_type: String,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub async fn book_deep_dive_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: DeepDivePayload,
) -> Response {
    if !VALID_CONTENT_TYPES.contains(&payload.content_type.as_str()) {
        return err_resp(
            StatusCode::BAD_REQUEST,
            format!("Unknown content type: {}", payload.content_type),
        );
    }
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &payload.book_id)?;
        let parent = load_page_file(&broot, &payload.parent_page_id)?;
        let rev = claim_revision(
            &broot,
            &mut manifest,
            payload.expected_revision,
            true,
            "deep_dive",
        )?;
        let pid = new_id("pg");
        let blocks = synthesize_blocks_for_page(&payload.topic, &payload.content_type, &[]);
        let subpage = json!({
            "id": pid,
            "book_id": payload.book_id,
            "chapter_id": parent["chapter_id"],
            "chapter_title": parent["chapter_title"],
            "order": parent["order"].as_i64().unwrap_or(0) + 100,
            "title": format!("Deep Dive: {}", payload.topic.trim()),
            "content_type": payload.content_type,
            "status": "ready",
            "parent_page_id": payload.parent_page_id,
            "source_block_id": payload.block_id,
            "blocks": blocks,
            "updated_at": now_ts(),
        });
        save_page_file(&broot, &subpage)?;
        Ok(json!({ "page": subpage, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct QuizAttemptPayload {
    pub book_id: String,
    pub page_id: String,
    #[serde(default)]
    pub block_id: String,
    #[serde(default)]
    pub answer: String,
    #[serde(default)]
    pub is_correct: Option<bool>,
}

pub async fn book_quiz_attempt_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: QuizAttemptPayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, _) = load_book_manifest(&book_dir, &payload.book_id)?;
        let page = load_page_file(&broot, &payload.page_id)?;
        let computed_correct = if let Some(b) = payload.is_correct {
            b
        } else {
            page["blocks"]
                .as_array()
                .and_then(|arr| arr.iter().find(|blk| blk["id"] == payload.block_id))
                .and_then(|blk| blk["data"]["correct_answer"].as_str())
                .is_some_and(|ca| ca.trim().eq_ignore_ascii_case(payload.answer.trim()))
        };
        let mut progress = load_progress(&broot, &payload.book_id);
        let attempt = json!({
            "page_id": payload.page_id,
            "block_id": payload.block_id,
            "answer": payload.answer,
            "is_correct": computed_correct,
            "timestamp": now_ts(),
        });
        if let Some(arr) = progress
            .as_object_mut()
            .expect("prog obj")
            .entry("quiz_attempts".to_string())
            .or_insert_with(|| json!([]))
            .as_array_mut()
        {
            arr.push(attempt.clone());
        }
        save_progress(&broot, &progress)?;
        Ok(json!({
            "is_correct": computed_correct,
            "attempt": attempt,
            "progress": progress,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct BookProgressPayload {
    pub book_id: String,
    pub page_id: String,
}

pub async fn book_progress_visit_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: BookProgressPayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, _) = load_book_manifest(&book_dir, &payload.book_id)?;
        let mut progress = load_progress(&broot, &payload.book_id);
        if let Some(obj) = progress.as_object_mut() {
            let visited = obj
                .entry("visited_page_ids".to_string())
                .or_insert_with(|| json!([]))
                .as_array_mut()
                .expect("arr");
            if !visited.iter().any(|v| v.as_str() == Some(&payload.page_id)) {
                visited.push(json!(payload.page_id));
            }
            obj.insert("last_page_id".to_string(), json!(payload.page_id));
            obj.insert("updated_at".to_string(), json!(now_ts()));
        }
        save_progress(&broot, &progress)?;
        Ok(json!({ "progress": progress }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn book_progress_bookmark_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: BookProgressPayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, _) = load_book_manifest(&book_dir, &payload.book_id)?;
        let mut progress = load_progress(&broot, &payload.book_id);
        if let Some(obj) = progress.as_object_mut() {
            let bms = obj
                .entry("bookmarks".to_string())
                .or_insert_with(|| json!([]))
                .as_array_mut()
                .expect("arr");
            if let Some(pos) = bms
                .iter()
                .position(|v| v.as_str() == Some(&payload.page_id))
            {
                bms.remove(pos);
            } else {
                bms.push(json!(payload.page_id));
            }
            obj.insert("updated_at".to_string(), json!(now_ts()));
        }
        save_progress(&broot, &progress)?;
        Ok(json!({ "progress": progress }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct SupplementPayload {
    pub book_id: String,
    pub page_id: String,
    pub topic: String,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub async fn book_supplement_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: SupplementPayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &payload.book_id)?;
        let rev = claim_revision(
            &broot,
            &mut manifest,
            payload.expected_revision,
            true,
            "supplement",
        )?;
        let mut page = load_page_file(&broot, &payload.page_id)?;
        let blk = json!({
            "id": new_id("blk"),
            "type": "callout",
            "title": format!("Targeted Review: {}", payload.topic.trim()),
            "body": format!("Extra reinforcement notes focusing on **{}** with step-by-step guidance.", payload.topic.trim()),
            "status": "ready",
            "params": { "variant": "supplement" },
            "data": {},
        });
        page.as_object_mut()
            .expect("page")
            .entry("blocks".to_string())
            .or_insert_with(|| json!([]))
            .as_array_mut()
            .expect("arr")
            .push(blk.clone());
        save_page_file(&broot, &page)?;
        Ok(json!({ "block": blk, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct PageChatSessionPayload {
    pub book_id: String,
    pub page_id: String,
    pub session_id: String,
}

pub async fn book_page_chat_session_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: PageChatSessionPayload,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &payload.book_id)?;
        let _ = load_page_file(&broot, &payload.page_id)?;
        if let Some(map) = manifest
            .as_object_mut()
            .expect("manifest")
            .entry("page_chat_sessions".to_string())
            .or_insert_with(|| json!({}))
            .as_object_mut()
        {
            map.insert(payload.page_id, json!(payload.session_id.trim()));
        }
        atomic_write_json(&broot.join("manifest.json"), &manifest)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "book": manifest }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 8. Export, Health, Fingerprints, Lifecycle (6 routes) ────────────────

pub async fn book_export_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res =
        tokio::task::spawn_blocking(move || -> Result<(String, String), (StatusCode, String)> {
            let (broot, manifest) = load_book_manifest(&book_dir, &book_id)?;
            let title = manifest["title"].as_str().unwrap_or(&book_id);
            let mut md = format!("# {title}\n\n");
            if let Some(desc) = manifest["description"].as_str()
                && !desc.trim().is_empty()
            {
                md.push_str(&format!("{desc}\n\n"));
            }
            for page in list_book_pages(&broot) {
                let ptitle = page["title"].as_str().unwrap_or("Page");
                md.push_str(&format!("## {ptitle}\n\n"));
                if let Some(blocks) = page["blocks"].as_array() {
                    for b in blocks {
                        if let Some(bt) = b["title"].as_str()
                            && !bt.is_empty()
                        {
                            md.push_str(&format!("### {bt}\n\n"));
                        }
                        if let Some(body) = b["body"].as_str()
                            && !body.is_empty()
                        {
                            md.push_str(&format!("{body}\n\n"));
                        }
                    }
                }
            }
            Ok((md, format!("{book_id}.md")))
        })
        .await;

    match res {
        Ok(Ok((md, fname))) => {
            let mut resp = Response::new(Body::from(md));
            *resp.status_mut() = StatusCode::OK;
            resp.headers_mut().insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/markdown; charset=utf-8"),
            );
            if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"{fname}\"")) {
                resp.headers_mut().insert(header::CONTENT_DISPOSITION, v);
            }
            resp
        }
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn book_detail_health_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let kb_root = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, manifest) = load_book_manifest(&book_dir, &book_id)?;
        let pages = list_book_pages(&broot);
        let stale: Vec<Value> = manifest["stale_page_ids"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        let attached_kbs: HashSet<String> = manifest["knowledge_bases"]
            .as_array()
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default();
        let removed_kbs: Vec<String> = attached_kbs
            .into_iter()
            .filter(|kb| !kb_root.join(kb).is_dir())
            .collect();
        let log_lines = fs::read_to_string(broot.join("log.md"))
            .map(|s| s.lines().count())
            .unwrap_or(0);
        Ok(json!({
            "kb_drift": {
                "book_id": book_id,
                "has_drift": !stale.is_empty() || !removed_kbs.is_empty(),
                "new_kbs": [],
                "removed_kbs": removed_kbs,
                "changed_kbs": [],
                "stale_page_ids": stale,
            },
            "log_health": {
                "entries": log_lines,
                "healthy": true,
            },
            "generation": generation_summary(&manifest, &pages),
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct RefreshFingerprintsQuery {
    #[serde(default)]
    pub force: bool,
    pub expected_revision: Option<i64>,
}

pub async fn book_refresh_fingerprints_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    query: RefreshFingerprintsQuery,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &book_id)?;
        let has_stale = manifest["stale_page_ids"]
            .as_array()
            .is_some_and(|a| !a.is_empty());
        if has_stale && !query.force {
            return Err((
                StatusCode::CONFLICT,
                "Stale pages remain; pass force=true to dismiss.".to_string(),
            ));
        }
        let rev = claim_revision(
            &broot,
            &mut manifest,
            query.expected_revision,
            true,
            "refresh_fingerprints",
        )?;
        if let Some(obj) = manifest.as_object_mut() {
            obj.insert("stale_page_ids".to_string(), json!([]));
        }
        atomic_write_json(&broot.join("manifest.json"), &manifest)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "book_id": book_id, "refreshed": true, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct LifecyclePayload {
    pub book_id: String,
    #[serde(default)]
    pub auto_compile: bool,
    #[serde(default)]
    pub expected_revision: Option<i64>,
}

pub async fn book_lifecycle_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: LifecyclePayload,
    action: &'static str,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &payload.book_id)?;
        let strict = action == "rebuild";
        let rev = claim_revision(
            &broot,
            &mut manifest,
            payload.expected_revision,
            strict,
            action,
        )?;
        let mut pages = list_book_pages(&broot);
        let new_status = match action {
            "pause" => "paused",
            "resume" => {
                for p in &mut pages {
                    if p["status"] != "ready" {
                        let title = p["title"].as_str().unwrap_or("Page").to_string();
                        let ctype = p["content_type"].as_str().unwrap_or("concept").to_string();
                        if let Some(obj) = p.as_object_mut() {
                            obj.insert(
                                "blocks".to_string(),
                                Value::Array(synthesize_blocks_for_page(&title, &ctype, &[])),
                            );
                            obj.insert("status".to_string(), json!("ready"));
                        }
                        let _ = save_page_file(&broot, p);
                    }
                }
                "ready"
            }
            "rebuild" => {
                for p in &mut pages {
                    let title = p["title"].as_str().unwrap_or("Page").to_string();
                    let ctype = p["content_type"].as_str().unwrap_or("concept").to_string();
                    if let Some(obj) = p.as_object_mut() {
                        if payload.auto_compile {
                            obj.insert(
                                "blocks".to_string(),
                                Value::Array(synthesize_blocks_for_page(&title, &ctype, &[])),
                            );
                            obj.insert("status".to_string(), json!("ready"));
                        } else {
                            obj.insert("blocks".to_string(), json!([]));
                            obj.insert("status".to_string(), json!("pending"));
                        }
                    }
                    let _ = save_page_file(&broot, p);
                }
                if payload.auto_compile {
                    "ready"
                } else {
                    "spine_ready"
                }
            }
            _ => "ready",
        };
        if let Some(obj) = manifest.as_object_mut() {
            obj.insert("status".to_string(), json!(new_status));
        }
        atomic_write_json(&broot.join("manifest.json"), &manifest)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "pages": pages, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 9. Proposal-Only Book Edits: preview, list, apply, undo (4 routes) ───

fn load_edits(broot: &Path) -> Vec<Value> {
    read_json(&broot.join("edits.json"))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default()
}

pub async fn book_preview_edit_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    mut payload: Map<String, Value>,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, manifest) = load_book_manifest(&book_dir, &book_id)?;
        let page_id = payload
            .get("page_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let block_id = payload
            .get("block_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let page = load_page_file(&broot, &page_id)?;
        let before_body = page["blocks"]
            .as_array()
            .and_then(|arr| arr.iter().find(|b| b["id"] == block_id))
            .and_then(|b| b["body"].as_str())
            .unwrap_or("")
            .to_string();
        let edit_id = new_id("edit");
        let after_body = payload
            .get("body")
            .or_else(|| payload.get("new_body"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        payload.insert("edit_id".to_string(), json!(edit_id));
        payload.insert("id".to_string(), json!(edit_id));
        payload.insert("book_id".to_string(), json!(book_id));
        payload.insert("status".to_string(), json!("proposed"));
        payload.insert("before_body".to_string(), json!(before_body));
        payload.insert("after_body".to_string(), json!(after_body));
        payload.insert("base_revision".to_string(), manifest["revision"].clone());
        payload.insert("created_at".to_string(), json!(now_ts()));
        let rec = Value::Object(payload);

        let mut edits = load_edits(&broot);
        edits.push(rec.clone());
        atomic_write_json(&broot.join("edits.json"), &Value::Array(edits))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "edit": rec, "book_revision": manifest["revision"] }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ListEditsQuery {
    pub page_id: Option<String>,
}

pub async fn book_list_edits_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    query: ListEditsQuery,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, _) = load_book_manifest(&book_dir, &book_id)?;
        let mut edits = load_edits(&broot);
        if let Some(ref pid) = query.page_id
            && !pid.trim().is_empty()
        {
            edits.retain(|e| e["page_id"].as_str() == Some(pid.trim()));
        }
        Ok(json!({ "edits": edits }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct ApplyEditPayload {
    pub expected_revision: i64,
}

pub async fn book_apply_or_undo_edit_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    book_id: String,
    edit_id: String,
    payload: ApplyEditPayload,
    undo: bool,
) -> Response {
    let book_dir = paths.book_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (broot, mut manifest) = load_book_manifest(&book_dir, &book_id)?;
        let mut edits = load_edits(&broot);
        let Some(pos) = edits
            .iter()
            .position(|e| e["edit_id"] == edit_id || e["id"] == edit_id)
        else {
            return Err((StatusCode::CONFLICT, "Book edit not found".to_string()));
        };
        let rev = claim_revision(
            &broot,
            &mut manifest,
            Some(payload.expected_revision),
            true,
            if undo { "undo_edit" } else { "apply_edit" },
        )?;
        let page_id = edits[pos]["page_id"].as_str().unwrap_or("").to_string();
        let block_id = edits[pos]["block_id"].as_str().unwrap_or("").to_string();
        let target_body = if undo {
            edits[pos]["before_body"].as_str().unwrap_or("").to_string()
        } else {
            edits[pos]["after_body"].as_str().unwrap_or("").to_string()
        };
        let mut page = load_page_file(&broot, &page_id)?;
        if let Some(blocks) = page.get_mut("blocks").and_then(Value::as_array_mut)
            && let Some(blk) = blocks.iter_mut().find(|b| b["id"] == block_id)
            && let Some(obj) = blk.as_object_mut()
        {
            obj.insert("body".to_string(), json!(target_body));
        }
        save_page_file(&broot, &page)?;
        if let Some(eobj) = edits[pos].as_object_mut() {
            eobj.insert(
                "status".to_string(),
                json!(if undo { "reverted" } else { "applied" }),
            );
            eobj.insert("applied_revision".to_string(), json!(rev));
        }
        let updated_edit = edits[pos].clone();
        atomic_write_json(&broot.join("edits.json"), &Value::Array(edits))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "edit": updated_edit, "page": page, "book_revision": rev }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}
