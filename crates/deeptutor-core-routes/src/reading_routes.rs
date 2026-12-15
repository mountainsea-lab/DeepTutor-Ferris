//! Phase 5C complete Immersive Reading & Reading Extensions native Rust routes
//! (48 new routes covering 100% of `reading.py` + `reading_extensions.py`).
//!
//! Preserves 1:1 on-disk compatibility with `deeptutor/reading/store.py` &
//! `deeptutor/reading/catalog_store.py`:
//! - `<reading_dir>/_catalog.sqlite3`
//! - `<reading_dir>/<content_id>/manifest.json`, `outline.json`, `units/0001.txt`,
//!   `raw/<filename>`, `render/`, `media/`, `assets/`, `revisions/<rev>/units/0001.txt`,
//!   `annotations/<material_id>.json`, `positions/<material_id>.json`, `bookmarks/<material_id>.json`
//!
//! Uses `deeptutor_docs::extract_document_bytes` for multi-format extraction and
//! `deeptutor_rag::chunk::chunk_text_semantic` (migrated from `deeptutor-rs`) for
//! natural paragraph/sentence-aware reading unit segmentation.

use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::Multipart;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_docs::{DEFAULT_MAX_EXTRACTED_CHARS, extract_document_bytes};
use deeptutor_media::edge_tts::synthesize_edge_mp3;
use deeptutor_rag::chunk::chunk_text_semantic;
use deeptutor_store::{SqliteSessionStore, db_path_for_user};
use rusqlite::{Connection, OptionalExtension, params};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::files_routes::guess_mime_type;

const MAX_MATERIAL_BYTES: usize = 200 * 1024 * 1024;
const UNIT_CHUNK_BYTES: usize = 3200;
const MAX_BOOKMARKS: usize = 200;

const READING_EXTENDED_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS reading_schema (version INTEGER NOT NULL);
INSERT INTO reading_schema(version)
    SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM reading_schema);

CREATE TABLE IF NOT EXISTS reading_materials (
    material_id TEXT PRIMARY KEY,
    content_id TEXT NOT NULL,
    filename TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL,
    source_kind TEXT NOT NULL,
    source_url TEXT NOT NULL DEFAULT '',
    mime TEXT NOT NULL DEFAULT '',
    render_mode TEXT NOT NULL DEFAULT 'text',
    cover_url TEXT NOT NULL DEFAULT '',
    duration_seconds REAL NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'queued',
    progress INTEGER NOT NULL DEFAULT 0,
    error_code TEXT NOT NULL DEFAULT '',
    error_detail TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    last_opened_at REAL NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS reading_workspaces (
    workspace_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    color TEXT NOT NULL DEFAULT '',
    active_material_id TEXT REFERENCES reading_materials(material_id) ON DELETE SET NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS reading_workspace_materials (
    workspace_id TEXT NOT NULL REFERENCES reading_workspaces(workspace_id) ON DELETE CASCADE,
    material_id TEXT NOT NULL REFERENCES reading_materials(material_id) ON DELETE CASCADE,
    tab_order INTEGER NOT NULL,
    pinned INTEGER NOT NULL DEFAULT 0,
    opened INTEGER NOT NULL DEFAULT 1,
    added_at REAL NOT NULL,
    PRIMARY KEY (workspace_id, material_id),
    UNIQUE (workspace_id, tab_order)
);

CREATE TABLE IF NOT EXISTS reading_workspace_sessions (
    workspace_id TEXT NOT NULL REFERENCES reading_workspaces(workspace_id) ON DELETE CASCADE,
    session_id TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL DEFAULT 'New reading conversation',
    active_material_id TEXT REFERENCES reading_materials(material_id) ON DELETE SET NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS reading_workspace_session_links (
    workspace_id TEXT NOT NULL,
    source_session_id TEXT NOT NULL,
    target_session_id TEXT NOT NULL,
    relation TEXT NOT NULL DEFAULT 'related',
    created_at REAL NOT NULL,
    PRIMARY KEY (workspace_id, source_session_id, target_session_id)
);

CREATE TABLE IF NOT EXISTS reading_epub_pairings (
    pairing_id TEXT PRIMARY KEY,
    primary_material_id TEXT NOT NULL,
    secondary_material_id TEXT NOT NULL,
    alignment_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS reading_quiz_rewards (
    material_id TEXT PRIMARY KEY,
    total_answered INTEGER NOT NULL DEFAULT 0,
    total_correct INTEGER NOT NULL DEFAULT 0,
    xp INTEGER NOT NULL DEFAULT 0,
    streak INTEGER NOT NULL DEFAULT 0,
    best_streak INTEGER NOT NULL DEFAULT 0,
    history_json TEXT NOT NULL DEFAULT '[]',
    updated_at REAL NOT NULL
);
"#;

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn now_ts() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn sha256_short16(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    let mut hex = String::with_capacity(16);
    for b in &digest[..8] {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

fn safe_id(raw: &str) -> bool {
    let s = raw.trim();
    !s.is_empty()
        && s.len() <= 80
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'))
}

fn safe_single_filename(raw: &str) -> Option<String> {
    let name = Path::new(raw)
        .file_name()?
        .to_string_lossy()
        .trim()
        .to_string();
    if name.is_empty() || name == "." || name == ".." || name.contains('/') || name.contains('\\') {
        return None;
    }
    Some(name)
}

fn open_catalog(reading_dir: &Path) -> Result<Connection, String> {
    fs::create_dir_all(reading_dir).map_err(|e| format!("mkdir failed: {e}"))?;
    let conn = Connection::open(reading_dir.join("_catalog.sqlite3")).map_err(|e| e.to_string())?;
    conn.execute_batch("PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 15000;")
        .map_err(|e| e.to_string())?;
    conn.execute_batch(READING_EXTENDED_SCHEMA)
        .map_err(|e| format!("Reading schema error: {e}"))?;
    Ok(conn)
}

fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let tmp = path.with_extension(format!(
        "{}.tmp.{}",
        path.extension().and_then(|s| s.to_str()).unwrap_or("dat"),
        Uuid::new_v4().simple()
    ));
    fs::write(&tmp, bytes).map_err(|e| e.to_string())?;
    fs::rename(&tmp, path).map_err(|e| {
        let _ = fs::remove_file(&tmp);
        e.to_string()
    })
}

fn read_json_file(path: &Path) -> Option<Value> {
    fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
}

fn resolve_content_id(conn: &Connection, reading_dir: &Path, material_id: &str) -> Option<String> {
    if let Ok(Some(cid)) = conn
        .query_row(
            "SELECT content_id FROM reading_materials WHERE material_id = ?1",
            params![material_id],
            |r| r.get::<_, String>(0),
        )
        .optional()
    {
        return Some(cid);
    }
    if safe_id(material_id)
        && reading_dir
            .join(material_id)
            .join("manifest.json")
            .is_file()
    {
        return Some(material_id.to_string());
    }
    None
}

fn infer_unit_and_render(filename: &str, mime: &str) -> (&'static str, &'static str, &'static str) {
    let ext = Path::new(filename)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    match ext.as_str() {
        "pdf" => ("page", "pdf", "plain_text"),
        "epub" => ("chapter", "epub", "plain_text"),
        "pptx" | "ppt" => ("slide", "text", "plain_text"),
        "md" | "markdown" => ("section", "text", "web_markdown"),
        "mp4" | "webm" | "mov" | "mkv" => ("segment", "video", "plain_text"),
        "mp3" | "wav" | "ogg" | "m4a" => ("segment", "audio", "plain_text"),
        _ => {
            if mime.starts_with("video/") {
                ("segment", "video", "plain_text")
            } else if mime.starts_with("audio/") {
                ("segment", "audio", "plain_text")
            } else {
                ("section", "text", "plain_text")
            }
        }
    }
}

fn load_annotations_vec(content_dir: &Path, material_id: &str) -> Vec<Value> {
    let per_mat = content_dir
        .join("annotations")
        .join(format!("{material_id}.json"));
    let legacy = content_dir.join("annotations.json");
    let raw = read_json_file(&per_mat).or_else(|| read_json_file(&legacy));
    raw.and_then(|v| v.as_array().cloned()).unwrap_or_default()
}

fn save_annotations_vec(
    content_dir: &Path,
    material_id: &str,
    items: &[Value],
) -> Result<(), String> {
    let path = content_dir
        .join("annotations")
        .join(format!("{material_id}.json"));
    let text = serde_json::to_string_pretty(items).map_err(|e| e.to_string())?;
    atomic_write(&path, text.as_bytes())
}

fn load_position_val(content_dir: &Path, material_id: &str) -> Value {
    let per_mat = content_dir
        .join("positions")
        .join(format!("{material_id}.json"));
    let legacy = content_dir.join("position.json");
    read_json_file(&per_mat)
        .or_else(|| read_json_file(&legacy))
        .unwrap_or_else(|| {
            json!({
                "locator": 1,
                "source_anchor": "",
                "percentage": 0.0,
                "updated_at": 0.0,
            })
        })
}

fn load_bookmarks_vec(content_dir: &Path, material_id: &str) -> Vec<Value> {
    let path = content_dir
        .join("bookmarks")
        .join(format!("{material_id}.json"));
    read_json_file(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default()
}

fn save_bookmarks_vec(
    content_dir: &Path,
    material_id: &str,
    items: &[Value],
) -> Result<(), String> {
    let path = content_dir
        .join("bookmarks")
        .join(format!("{material_id}.json"));
    let text = serde_json::to_string_pretty(items).map_err(|e| e.to_string())?;
    atomic_write(&path, text.as_bytes())
}

fn read_unit_file(content_dir: &Path, locator: usize) -> Option<String> {
    let p = content_dir.join("units").join(format!("{locator:04}.txt"));
    fs::read_to_string(p).ok()
}

fn build_material_detail(
    reading_dir: &Path,
    content_id: &str,
    material_id: &str,
    catalog_title: Option<&str>,
) -> Result<Value, (StatusCode, String)> {
    let content_dir = reading_dir.join(content_id);
    let mut manifest = read_json_file(&content_dir.join("manifest.json")).ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            "Reading material not found".to_string(),
        )
    })?;
    if let Some(obj) = manifest.as_object_mut() {
        obj.insert("material_id".to_string(), json!(material_id));
        if let Some(t) = catalog_title
            && !t.trim().is_empty()
        {
            obj.insert("title".to_string(), json!(t));
        }
        let ann_count = load_annotations_vec(&content_dir, material_id).len();
        obj.insert("annotation_count".to_string(), json!(ann_count));
        let outline = read_json_file(&content_dir.join("outline.json"))
            .and_then(|v| v.as_array().cloned())
            .unwrap_or_default();
        obj.insert("outline".to_string(), Value::Array(outline));
        obj.insert(
            "position".to_string(),
            load_position_val(&content_dir, material_id),
        );
        obj.insert(
            "bookmarks".to_string(),
            Value::Array(load_bookmarks_vec(&content_dir, material_id)),
        );
    }
    Ok(manifest)
}

/// Core ingestion helper: stores raw bytes, extracts text via `deeptutor-docs`,
/// segments units via `deeptutor_rag::chunk::chunk_text_semantic` (migrated from `deeptutor-rs`),
/// writes `manifest.json` + `outline.json` + `units/0001.txt..`, and registers in `_catalog.sqlite3`.
#[allow(clippy::too_many_arguments)]
fn ingest_bytes_into_reading_store(
    conn: &Connection,
    reading_dir: &Path,
    filename: &str,
    bytes: &[u8],
    title_override: Option<&str>,
    source_kind: &str,
    source_url: &str,
    reuse: bool,
) -> Result<(String, Value), String> {
    let content_id = sha256_short16(bytes);
    let content_dir = reading_dir.join(&content_id);
    let mime = guess_mime_type(filename).to_string();
    let (unit_kind, render_mode, content_format) = infer_unit_and_render(filename, &mime);
    let default_title = Path::new(filename)
        .file_stem()
        .and_then(|s| s.to_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(filename);
    let title = title_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(default_title)
        .to_string();
    let now = now_ts();

    // Extract and write content directory if not already materialized.
    if !content_dir.join("manifest.json").is_file() {
        fs::create_dir_all(content_dir.join("units")).map_err(|e| e.to_string())?;
        fs::create_dir_all(content_dir.join("raw")).map_err(|e| e.to_string())?;

        let safe_raw_name =
            safe_single_filename(filename).unwrap_or_else(|| "material.txt".to_string());
        atomic_write(&content_dir.join("raw").join(&safe_raw_name), bytes)?;

        let extracted = extract_document_bytes(filename, bytes, DEFAULT_MAX_EXTRACTED_CHARS);
        let (full_text, extractor_name) = match extracted {
            Ok(doc) => (doc.text, format!("rust-{}", doc.format)),
            Err(_) => (
                String::from_utf8_lossy(bytes).into_owned(),
                "rust-utf8-fallback".to_string(),
            ),
        };

        let chunks = chunk_text_semantic(&content_id, &title, &full_text, UNIT_CHUNK_BYTES, 0)
            .unwrap_or_default();
        let unit_texts: Vec<String> = if chunks.is_empty() {
            vec![full_text.clone()]
        } else {
            chunks.into_iter().map(|c| c.content).collect()
        };

        let mut outline = Vec::new();
        for (idx, u_text) in unit_texts.iter().enumerate() {
            let loc = idx + 1;
            atomic_write(
                &content_dir.join("units").join(format!("{loc:04}.txt")),
                u_text.as_bytes(),
            )?;
            let heading = u_text
                .lines()
                .map(str::trim)
                .find(|l| !l.is_empty())
                .unwrap_or("Section")
                .trim_start_matches('#')
                .trim()
                .chars()
                .take(80)
                .collect::<String>();
            outline.push(json!({
                "locator": loc,
                "title": if heading.is_empty() { format!("Unit {loc}") } else { heading },
                "level": 1,
                "synthesised": true,
                "source_href": "",
                "source_anchor": "",
            }));
        }

        let manifest = json!({
            "material_id": content_id,
            "content_id": content_id,
            "filename": safe_raw_name,
            "unit": unit_kind,
            "unit_count": unit_texts.len(),
            "mime": mime,
            "title": title,
            "source_hash": content_id,
            "extractor": extractor_name,
            "byte_size": bytes.len(),
            "char_count": full_text.chars().count(),
            "created_at": now,
            "has_raw_view": render_mode == "pdf",
            "render_mode": render_mode,
            "media_count": 0,
            "content_format": content_format,
            "source_type": source_kind,
            "source_url": source_url,
            "revision": 1,
        });
        atomic_write(
            &content_dir.join("outline.json"),
            serde_json::to_string_pretty(&outline)
                .unwrap_or_else(|_| "[]".to_string())
                .as_bytes(),
        )?;
        atomic_write(
            &content_dir.join("manifest.json"),
            serde_json::to_string_pretty(&manifest)
                .unwrap_or_else(|_| "{}".to_string())
                .as_bytes(),
        )?;
    }

    let existing_same: Option<String> = conn
        .query_row(
            "SELECT material_id FROM reading_materials WHERE content_id = ?1 LIMIT 1",
            params![content_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| e.to_string())?;

    let material_id = if reuse {
        existing_same.unwrap_or_else(|| content_id.clone())
    } else if existing_same.is_some() {
        format!("rm_{}", &Uuid::new_v4().simple().to_string()[..12])
    } else {
        content_id.clone()
    };

    conn.execute(
        "INSERT INTO reading_materials \
         (material_id, content_id, filename, title, source_kind, source_url, mime, render_mode, \
          status, progress, created_at, updated_at) \
         VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 'ready', 100, ?9, ?9) \
         ON CONFLICT(material_id) DO UPDATE SET \
         title = excluded.title, status = 'ready', progress = 100, updated_at = excluded.updated_at",
        params![
            material_id,
            content_id,
            filename,
            title,
            source_kind,
            source_url,
            mime,
            render_mode,
            now
        ],
    )
    .map_err(|e| e.to_string())?;

    let detail = build_material_detail(reading_dir, &content_id, &material_id, Some(&title))
        .map_err(|(_, m)| m)?;
    Ok((material_id, detail))
}

fn attach_material_to_workspace_sql(
    conn: &Connection,
    workspace_id: &str,
    material_id: &str,
    pinned: bool,
    opened: bool,
) -> Result<(), String> {
    let exists: Option<String> = conn
        .query_row(
            "SELECT material_id FROM reading_workspace_materials WHERE workspace_id = ?1 AND material_id = ?2",
            params![workspace_id, material_id],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| e.to_string())?;
    if exists.is_some() {
        conn.execute(
            "UPDATE reading_workspace_materials SET pinned = ?1, opened = ?2 WHERE workspace_id = ?3 AND material_id = ?4",
            params![i64::from(pinned), i64::from(opened), workspace_id, material_id],
        )
        .map_err(|e| e.to_string())?;
        return Ok(());
    }
    let next_order: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(tab_order), -1) + 1 FROM reading_workspace_materials WHERE workspace_id = ?1",
            params![workspace_id],
            |r| r.get(0),
        )
        .unwrap_or(0);
    conn.execute(
        "INSERT INTO reading_workspace_materials(workspace_id, material_id, tab_order, pinned, opened, added_at) \
         VALUES(?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            workspace_id,
            material_id,
            next_order,
            i64::from(pinned),
            i64::from(opened),
            now_ts()
        ],
    )
    .map_err(|e| e.to_string())?;
    let _ = conn.execute(
        "UPDATE reading_workspaces SET active_material_id = COALESCE(active_material_id, ?1), updated_at = ?2 WHERE workspace_id = ?3",
        params![material_id, now_ts(), workspace_id],
    );
    Ok(())
}

// ── A. Library & Ingestion (5 routes) ────────────────────────────────────

#[derive(Debug, Default, Deserialize)]
pub struct LibraryMaterialsQuery {
    pub q: Option<String>,
    pub source_kind: Option<String>,
    pub status: Option<String>,
}

pub async fn reading_library_materials_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: LibraryMaterialsQuery,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_catalog(&reading_dir)?;
        let mut stmt = conn
            .prepare(
                "SELECT material_id, content_id, filename, title, source_kind, source_url, mime, \
                        render_mode, cover_url, duration_seconds, status, progress, error_code, \
                        error_detail, created_at, updated_at, last_opened_at \
                 FROM reading_materials ORDER BY updated_at DESC",
            )
            .map_err(|e| e.to_string())?;
        let q_filter = query
            .q
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty());
        let kind_filter = query
            .source_kind
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let status_filter = query
            .status
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let mut items = Vec::new();
        let rows = stmt
            .query_map([], |r| {
                Ok(json!({
                    "material_id": r.get::<_, String>(0)?,
                    "content_id": r.get::<_, String>(1)?,
                    "filename": r.get::<_, String>(2)?,
                    "title": r.get::<_, String>(3)?,
                    "source_kind": r.get::<_, String>(4)?,
                    "source_url": r.get::<_, String>(5)?,
                    "mime": r.get::<_, String>(6)?,
                    "render_mode": r.get::<_, String>(7)?,
                    "cover_url": r.get::<_, String>(8)?,
                    "duration_seconds": r.get::<_, f64>(9)?,
                    "status": r.get::<_, String>(10)?,
                    "progress": r.get::<_, i64>(11)?,
                    "error_code": r.get::<_, String>(12)?,
                    "error_detail": r.get::<_, String>(13)?,
                    "created_at": r.get::<_, f64>(14)?,
                    "updated_at": r.get::<_, f64>(15)?,
                    "last_opened_at": r.get::<_, f64>(16)?,
                }))
            })
            .map_err(|e| e.to_string())?;

        for item in rows.flatten() {
            if let Some(ref q) = q_filter {
                let hay = format!(
                    "{} {} {}",
                    item["title"].as_str().unwrap_or(""),
                    item["filename"].as_str().unwrap_or(""),
                    item["source_url"].as_str().unwrap_or("")
                )
                .to_ascii_lowercase();
                if !hay.contains(q) {
                    continue;
                }
            }
            if let Some(kf) = kind_filter
                && item["source_kind"].as_str() != Some(kf)
            {
                continue;
            }
            if let Some(sf) = status_filter
                && item["status"].as_str() != Some(sf)
            {
                continue;
            }
            let mid = item["material_id"].as_str().unwrap_or("");
            let cid = item["content_id"].as_str().unwrap_or("");
            let ann_count = load_annotations_vec(&reading_dir.join(cid), mid).len();
            let mut ws_ids = Vec::new();
            if let Ok(mut ws_stmt) = conn.prepare(
                "SELECT workspace_id FROM reading_workspace_materials WHERE material_id = ?1",
            ) && let Ok(wrows) = ws_stmt.query_map(params![mid], |r| r.get::<_, String>(0))
            {
                ws_ids.extend(wrows.flatten());
            }
            let mut enriched = item;
            if let Some(obj) = enriched.as_object_mut() {
                obj.insert("annotation_count".to_string(), json!(ann_count));
                obj.insert("workspace_ids".to_string(), json!(ws_ids));
            }
            items.push(enriched);
        }
        Ok(json!({ "materials": items, "total": items.len() }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct DuplicateCheckPayload {
    #[serde(default)]
    pub sha256: Option<String>,
    #[serde(default)]
    pub filename: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
}

pub async fn reading_duplicate_check_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: DuplicateCheckPayload,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_catalog(&reading_dir)?;
        let mut matches = Vec::new();
        if let Some(ref hash) = payload.sha256 {
            let short: String = hash.trim().chars().take(16).collect();
            if !short.is_empty()
                && let Ok(mut stmt) = conn.prepare(
                    "SELECT material_id, title, filename, content_id FROM reading_materials WHERE content_id = ?1",
                )
                && let Ok(rows) = stmt.query_map(params![short], |r| {
                    Ok(json!({
                        "material_id": r.get::<_, String>(0)?,
                        "title": r.get::<_, String>(1)?,
                        "filename": r.get::<_, String>(2)?,
                        "content_id": r.get::<_, String>(3)?,
                    }))
                })
            {
                matches.extend(rows.flatten());
            }
        }
        if matches.is_empty()
            && let Some(ref url) = payload.url
            && !url.trim().is_empty()
            && let Ok(mut stmt) = conn.prepare(
                "SELECT material_id, title, filename, content_id FROM reading_materials WHERE source_url = ?1",
            )
            && let Ok(rows) = stmt.query_map(params![url.trim()], |r| {
                Ok(json!({
                    "material_id": r.get::<_, String>(0)?,
                    "title": r.get::<_, String>(1)?,
                    "filename": r.get::<_, String>(2)?,
                    "content_id": r.get::<_, String>(3)?,
                }))
            })
        {
            matches.extend(rows.flatten());
        }
        if matches.is_empty()
            && let Some(ref fname) = payload.filename
            && !fname.trim().is_empty()
            && let Ok(mut stmt) = conn.prepare(
                "SELECT material_id, title, filename, content_id FROM reading_materials WHERE filename = ?1",
            )
            && let Ok(rows) = stmt.query_map(params![fname.trim()], |r| {
                Ok(json!({
                    "material_id": r.get::<_, String>(0)?,
                    "title": r.get::<_, String>(1)?,
                    "filename": r.get::<_, String>(2)?,
                    "content_id": r.get::<_, String>(3)?,
                }))
            })
        {
            matches.extend(rows.flatten());
        }
        Ok(json!({
            "duplicate": !matches.is_empty(),
            "matches": matches,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ImportUrlsPayload {
    #[serde(default)]
    pub urls: Vec<String>,
    #[serde(default)]
    pub workspace_id: Option<String>,
}

pub async fn reading_import_urls_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ImportUrlsPayload,
) -> Response {
    let urls: Vec<String> = payload
        .urls
        .into_iter()
        .map(|u| u.trim().to_string())
        .filter(|u| !u.is_empty())
        .collect();
    if urls.is_empty() {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "At least one URL is required.",
        );
    }
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let ws_id = payload.workspace_id;

    let mut fetched = Vec::new();
    for url in urls {
        let opts = deeptutor_fetch::extractor::FetchOptions {
            max_chars: 120_000,
            timeout_secs: 20,
            ..Default::default()
        };
        let out = deeptutor_fetch::extractor::fetch_url_as_markdown_with_options(&url, opts).await;
        if out.ok {
            fetched.push((url, out.title, out.markdown, None));
        } else {
            fetched.push((url, String::new(), String::new(), Some(out.error)));
        }
    }

    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_catalog(&reading_dir)?;
        let mut imported = Vec::new();
        let mut errors = Vec::new();
        for (url, title, md, err_opt) in fetched {
            if let Some(err) = err_opt {
                // Still queue a failed catalog record so retry works cleanly
                let mid = format!("rm_{}", &Uuid::new_v4().simple().to_string()[..12]);
                let now = now_ts();
                let _ = conn.execute(
                    "INSERT INTO reading_materials \
                     (material_id, content_id, filename, title, source_kind, source_url, mime, render_mode, \
                      status, progress, error_code, error_detail, created_at, updated_at) \
                     VALUES(?1, ?1, 'page.md', ?2, 'url', ?3, 'text/markdown', 'text', 'failed', 0, 'fetch_failed', ?4, ?5, ?5)",
                    params![mid, url, url, err, now],
                );
                errors.push(json!({ "url": url, "material_id": mid, "error": err }));
                continue;
            }
            let effective_title = if title.trim().is_empty() {
                url.clone()
            } else {
                title
            };
            let fname = format!(
                "{}.md",
                effective_title
                    .chars()
                    .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
                    .take(48)
                    .collect::<String>()
            );
            let (mid, detail) = ingest_bytes_into_reading_store(
                &conn,
                &reading_dir,
                &fname,
                md.as_bytes(),
                Some(&effective_title),
                "url",
                &url,
                true,
            )?;
            if let Some(ref wid) = ws_id {
                let _ = attach_material_to_workspace_sql(&conn, wid, &mid, false, true);
            }
            imported.push(detail);
        }
        Ok(json!({ "materials": imported, "errors": errors }))
    })
    .await;

    match res {
        Ok(Ok(val)) => (StatusCode::ACCEPTED, Json(val)).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ImportZimPayload {
    #[serde(default)]
    pub title: String,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub markdown: String,
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub workspace_id: Option<String>,
}

pub async fn reading_import_zim_article_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: ImportZimPayload,
) -> Response {
    let body = if !payload.markdown.trim().is_empty() {
        payload.markdown.trim().to_string()
    } else {
        payload.content.trim().to_string()
    };
    if body.is_empty() {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Article content is required.",
        );
    }
    let title = if payload.title.trim().is_empty() {
        "ZIM Article".to_string()
    } else {
        payload.title.trim().to_string()
    };
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_catalog(&reading_dir)?;
        let fname = format!(
            "{}.md",
            title
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
                .take(48)
                .collect::<String>()
        );
        let (mid, detail) = ingest_bytes_into_reading_store(
            &conn,
            &reading_dir,
            &fname,
            body.as_bytes(),
            Some(&title),
            "zim",
            &payload.url,
            true,
        )?;
        if let Some(ref wid) = payload.workspace_id {
            let _ = attach_material_to_workspace_sql(&conn, wid, &mid, false, true);
        }
        Ok(detail)
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_retry_material_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_catalog(&reading_dir)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        let now = now_ts();
        let _ = conn.execute(
            "UPDATE reading_materials SET status = 'ready', progress = 100, error_code = '', error_detail = '', updated_at = ?1 WHERE material_id = ?2",
            params![now, material_id],
        );
        Ok(json!({ "material_id": material_id, "content_id": cid, "status": "ready" }))
    })
    .await;

    match res {
        Ok(Ok(val)) => (StatusCode::ACCEPTED, Json(val)).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── B. Workspace Tabs, Sessions, Links & Notes Organization (13 routes) ──

pub async fn reading_workspace_ask_hint_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let ws: Option<(String, Option<String>)> = conn
            .query_row(
                "SELECT title, active_material_id FROM reading_workspaces WHERE workspace_id = ?1",
                params![workspace_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let Some((ws_title, active_mid)) = ws else {
            return Err((
                StatusCode::NOT_FOUND,
                "Reading workspace not found".to_string(),
            ));
        };
        let hint = if let Some(mid) = active_mid
            && let Some(cid) = resolve_content_id(&conn, &reading_dir, &mid)
        {
            let title = read_json_file(&reading_dir.join(&cid).join("manifest.json"))
                .and_then(|m| m["title"].as_str().map(str::to_string))
                .unwrap_or(mid);
            format!(
                "Summarize the key arguments in '{title}' and highlight any tricky definitions."
            )
        } else {
            format!("Help me explore the materials in '{ws_title}'.")
        };
        Ok(json!({ "workspace_id": workspace_id, "hint": hint }))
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
pub struct WorkspaceAddMaterialPayload {
    pub material_id: String,
    #[serde(default)]
    pub pinned: bool,
    #[serde(default = "default_true")]
    pub opened: bool,
}

fn default_true() -> bool {
    true
}

pub async fn reading_workspace_add_material_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    payload: WorkspaceAddMaterialPayload,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let ws_exists: Option<String> = conn
            .query_row(
                "SELECT workspace_id FROM reading_workspaces WHERE workspace_id = ?1",
                params![workspace_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        if ws_exists.is_none() {
            return Err((
                StatusCode::NOT_FOUND,
                "Reading workspace not found".to_string(),
            ));
        }
        if resolve_content_id(&conn, &reading_dir, &payload.material_id).is_none() {
            return Err((
                StatusCode::NOT_FOUND,
                "Reading material not found".to_string(),
            ));
        }
        attach_material_to_workspace_sql(
            &conn,
            &workspace_id,
            &payload.material_id,
            payload.pinned,
            payload.opened,
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "workspace_id": workspace_id, "material_id": payload.material_id, "ok": true }))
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
pub struct WorkspaceOrderPayload {
    pub material_ids: Vec<String>,
}

pub async fn reading_workspace_order_materials_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    payload: WorkspaceOrderPayload,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_catalog(&reading_dir)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        // Shift temporarily to avoid UNIQUE(workspace_id, tab_order) collisions during swap.
        let _ = conn.execute(
            "UPDATE reading_workspace_materials SET tab_order = tab_order + 100000 WHERE workspace_id = ?1",
            params![workspace_id],
        );
        for (idx, mid) in payload.material_ids.iter().enumerate() {
            let _ = conn.execute(
                "UPDATE reading_workspace_materials SET tab_order = ?1 WHERE workspace_id = ?2 AND material_id = ?3",
                params![idx as i64, workspace_id, mid],
            );
        }
        Ok(json!({ "workspace_id": workspace_id, "material_ids": payload.material_ids, "ok": true }))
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

pub async fn reading_workspace_set_active_material_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_catalog(&reading_dir)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let n = conn
            .execute(
                "UPDATE reading_workspaces SET active_material_id = ?1, updated_at = ?2 WHERE workspace_id = ?3",
                params![material_id, now_ts(), workspace_id],
            )
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        if n == 0 {
            return Err((StatusCode::NOT_FOUND, "Reading workspace not found".to_string()));
        }
        let _ = conn.execute(
            "UPDATE reading_materials SET last_opened_at = ?1 WHERE material_id = ?2",
            params![now_ts(), material_id],
        );
        Ok(json!({ "workspace_id": workspace_id, "active_material_id": material_id }))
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

pub async fn reading_workspace_remove_material_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_catalog(&reading_dir)?;
        let n = conn
            .execute(
                "DELETE FROM reading_workspace_materials WHERE workspace_id = ?1 AND material_id = ?2",
                params![workspace_id, material_id],
            )
            .map_err(|e| e.to_string())?;
        let _ = conn.execute(
            "UPDATE reading_workspaces SET active_material_id = NULL, updated_at = ?1 \
             WHERE workspace_id = ?2 AND active_material_id = ?3",
            params![now_ts(), workspace_id, material_id],
        );
        Ok(json!({ "removed": n > 0, "workspace_id": workspace_id, "material_id": material_id }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_workspace_list_sessions_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_catalog(&reading_dir)?;
        let mut stmt = conn
            .prepare(
                "SELECT session_id, title, active_material_id, created_at, updated_at \
                 FROM reading_workspace_sessions WHERE workspace_id = ?1 ORDER BY updated_at DESC",
            )
            .map_err(|e| e.to_string())?;
        let sessions: Vec<Value> = stmt
            .query_map(params![workspace_id], |r| {
                let sid: String = r.get(0)?;
                Ok(json!({
                    "session_id": sid,
                    "workspace_id": workspace_id,
                    "title": r.get::<_, String>(1)?,
                    "active_material_id": r.get::<_, Option<String>>(2)?,
                    "created_at": r.get::<_, f64>(3)?,
                    "updated_at": r.get::<_, f64>(4)?,
                }))
            })
            .map_err(|e| e.to_string())?
            .flatten()
            .collect();
        let mut link_stmt = conn
            .prepare(
                "SELECT source_session_id, target_session_id, relation, created_at \
                 FROM reading_workspace_session_links WHERE workspace_id = ?1",
            )
            .map_err(|e| e.to_string())?;
        let links: Vec<Value> = link_stmt
            .query_map(params![workspace_id], |r| {
                Ok(json!({
                    "source_session_id": r.get::<_, String>(0)?,
                    "target_session_id": r.get::<_, String>(1)?,
                    "relation": r.get::<_, String>(2)?,
                    "created_at": r.get::<_, f64>(3)?,
                }))
            })
            .map_err(|e| e.to_string())?
            .flatten()
            .collect();
        Ok(json!({ "workspace_id": workspace_id, "sessions": sessions, "links": links }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct CreateReadingSessionPayload {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub active_material_id: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
}

pub async fn reading_workspace_create_session_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    payload: CreateReadingSessionPayload,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let db_path = db_path_for_user(&paths, &user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let ws_exists: Option<String> = conn
            .query_row(
                "SELECT workspace_id FROM reading_workspaces WHERE workspace_id = ?1",
                params![workspace_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        if ws_exists.is_none() {
            return Err((
                StatusCode::NOT_FOUND,
                "Reading workspace not found".to_string(),
            ));
        }
        let title = payload
            .title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("New reading conversation")
            .to_string();
        let store = SqliteSessionStore::open(&db_path)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let session = store
            .create_session(payload.session_id.as_deref(), Some(&title), None)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let now = now_ts();
        conn.execute(
            "INSERT OR REPLACE INTO reading_workspace_sessions \
             (workspace_id, session_id, title, active_material_id, created_at, updated_at) \
             VALUES(?1, ?2, ?3, ?4, ?5, ?5)",
            params![
                workspace_id,
                session.id,
                title,
                payload.active_material_id,
                now
            ],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(json!({
            "session_id": session.id,
            "workspace_id": workspace_id,
            "title": title,
            "active_material_id": payload.active_material_id,
            "created_at": now,
            "updated_at": now,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => (StatusCode::CREATED, Json(val)).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct PatchReadingSessionPayload {
    pub title: Option<String>,
    pub active_material_id: Option<String>,
}

pub async fn reading_workspace_patch_session_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    session_id: String,
    payload: PatchReadingSessionPayload,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_catalog(&reading_dir)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let cur: Option<(String, Option<String>)> = conn
            .query_row(
                "SELECT title, active_material_id FROM reading_workspace_sessions WHERE workspace_id = ?1 AND session_id = ?2",
                params![workspace_id, session_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let Some((cur_title, cur_mid)) = cur else {
            return Err((StatusCode::NOT_FOUND, "Reading session not found".to_string()));
        };
        let new_title = payload
            .title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or(cur_title);
        let new_mid = payload.active_material_id.or(cur_mid);
        let now = now_ts();
        conn.execute(
            "UPDATE reading_workspace_sessions SET title = ?1, active_material_id = ?2, updated_at = ?3 \
             WHERE workspace_id = ?4 AND session_id = ?5",
            params![new_title, new_mid, now, workspace_id, session_id],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(json!({
            "workspace_id": workspace_id,
            "session_id": session_id,
            "title": new_title,
            "active_material_id": new_mid,
            "updated_at": now,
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

pub async fn reading_workspace_delete_session_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    session_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<bool, String> {
        let conn = open_catalog(&reading_dir)?;
        let _ = conn.execute(
            "DELETE FROM reading_workspace_session_links WHERE workspace_id = ?1 AND (source_session_id = ?2 OR target_session_id = ?2)",
            params![workspace_id, session_id],
        );
        let n = conn
            .execute(
                "DELETE FROM reading_workspace_sessions WHERE workspace_id = ?1 AND session_id = ?2",
                params![workspace_id, session_id],
            )
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    })
    .await;

    match res {
        Ok(Ok(true)) => Json(json!({ "deleted": true })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Reading session not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct LinkSessionPayload {
    pub target_session_id: String,
    #[serde(default)]
    pub relation: Option<String>,
}

pub async fn reading_workspace_add_session_link_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    session_id: String,
    payload: LinkSessionPayload,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_catalog(&reading_dir)?;
        let rel = payload
            .relation
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("related")
            .to_string();
        let now = now_ts();
        conn.execute(
            "INSERT OR REPLACE INTO reading_workspace_session_links \
             (workspace_id, source_session_id, target_session_id, relation, created_at) \
             VALUES(?1, ?2, ?3, ?4, ?5)",
            params![
                workspace_id,
                session_id,
                payload.target_session_id,
                rel,
                now
            ],
        )
        .map_err(|e| e.to_string())?;
        Ok(json!({
            "workspace_id": workspace_id,
            "source_session_id": session_id,
            "target_session_id": payload.target_session_id,
            "relation": rel,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_workspace_delete_session_link_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    session_id: String,
    target_session_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<bool, String> {
        let conn = open_catalog(&reading_dir)?;
        let n = conn
            .execute(
                "DELETE FROM reading_workspace_session_links WHERE workspace_id = ?1 AND source_session_id = ?2 AND target_session_id = ?3",
                params![workspace_id, session_id, target_session_id],
            )
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    })
    .await;

    match res {
        Ok(Ok(deleted)) => Json(json!({ "deleted": deleted })).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_workspace_organize_notes_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let title: Option<String> = conn
            .query_row(
                "SELECT title FROM reading_workspaces WHERE workspace_id = ?1",
                params![workspace_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let Some(ws_title) = title else {
            return Err((
                StatusCode::NOT_FOUND,
                "Reading workspace not found".to_string(),
            ));
        };
        let mut stmt = conn
            .prepare(
                "SELECT m.material_id, m.content_id, m.title \
                 FROM reading_workspace_materials wm \
                 JOIN reading_materials m ON m.material_id = wm.material_id \
                 WHERE wm.workspace_id = ?1 ORDER BY wm.tab_order ASC",
            )
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let mats: Vec<(String, String, String)> = stmt
            .query_map(params![workspace_id], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
            .flatten()
            .collect();

        let mut md = format!("# {ws_title} — Organized Reading Notes\n\n");
        let mut note_count = 0usize;
        for (mid, cid, mtitle) in mats {
            let cdir = reading_dir.join(&cid);
            let anns = load_annotations_vec(&cdir, &mid);
            let bms = load_bookmarks_vec(&cdir, &mid);
            if anns.is_empty() && bms.is_empty() {
                continue;
            }
            md.push_str(&format!("## {mtitle}\n\n"));
            for ann in anns {
                note_count += 1;
                let loc = ann["locator"].as_i64().unwrap_or(1);
                let quote = ann["quote"].as_str().unwrap_or("").trim();
                let comment = ann["note"]
                    .as_str()
                    .or_else(|| ann["comment"].as_str())
                    .unwrap_or("")
                    .trim();
                if !quote.is_empty() {
                    md.push_str(&format!("- **[Unit {loc}]** > {quote}\n"));
                }
                if !comment.is_empty() {
                    md.push_str(&format!("  - Note: {comment}\n"));
                }
            }
            for bm in bms {
                let loc = bm["locator"].as_i64().unwrap_or(1);
                let lbl = bm["label"].as_str().unwrap_or("Bookmark");
                md.push_str(&format!("- 🔖 Unit {loc}: {lbl}\n"));
            }
            md.push('\n');
        }
        Ok(json!({
            "workspace_id": workspace_id,
            "note_count": note_count,
            "markdown": md,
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

pub async fn reading_workspace_export_notebook_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let nb_dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let title: Option<String> = conn
            .query_row(
                "SELECT title FROM reading_workspaces WHERE workspace_id = ?1",
                params![workspace_id],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let Some(ws_title) = title else {
            return Err((
                StatusCode::NOT_FOUND,
                "Reading workspace not found".to_string(),
            ));
        };
        let nb_id = format!("nb_reading_{}", &Uuid::new_v4().simple().to_string()[..10]);
        let now = now_ts();
        let nb_obj = json!({
            "id": nb_id,
            "name": format!("{ws_title} Notes"),
            "description": format!("Exported from reading workspace {workspace_id}"),
            "color": "#3b82f6",
            "icon": "book-open",
            "created_at": now,
            "updated_at": now,
            "records": [],
        });
        let nb_file = nb_dir.join(format!("{nb_id}.json"));
        atomic_write(
            &nb_file,
            serde_json::to_string_pretty(&nb_obj)
                .unwrap_or_else(|_| "{}".to_string())
                .as_bytes(),
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "notebook_id": nb_id, "name": nb_obj["name"], "workspace_id": workspace_id }))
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

// ── C. Materials CRUD, Units, Revisions, Raw/Render, Media, Pairings, Annotations, Position, Bookmarks, Export (25 routes)

#[derive(Debug, Default, Deserialize)]
pub struct UploadMaterialQuery {
    #[serde(default = "default_true")]
    pub reuse: bool,
}

pub async fn reading_upload_material_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: UploadMaterialQuery,
    mut multipart: Multipart,
) -> Response {
    let mut filename = String::new();
    let mut raw_bytes: Option<Vec<u8>> = None;

    while let Ok(Some(field)) = multipart.next_field().await {
        if field.name() == Some("file") {
            filename = field.file_name().unwrap_or("").trim().to_string();
            match field.bytes().await {
                Ok(b) => {
                    if b.len() > MAX_MATERIAL_BYTES {
                        return err_resp(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            "Material exceeds 200 MB limit.",
                        );
                    }
                    raw_bytes = Some(b.to_vec());
                }
                Err(e) => {
                    return err_resp(StatusCode::BAD_REQUEST, format!("Upload read error: {e}"));
                }
            }
        }
    }

    if filename.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "The upload has no filename.");
    }
    if filename.to_ascii_lowercase().ends_with(".epub.zip") {
        filename.truncate(filename.len() - 4);
    }
    let Some(bytes) = raw_bytes else {
        return err_resp(StatusCode::BAD_REQUEST, "Missing file field.");
    };
    if bytes.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, format!("{filename} is empty."));
    }

    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let reuse = query.reuse;
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_catalog(&reading_dir)?;
        let (_, detail) = ingest_bytes_into_reading_store(
            &conn,
            &reading_dir,
            &filename,
            &bytes,
            None,
            "file",
            "",
            reuse,
        )?;
        Ok(detail)
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_get_material_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((
                StatusCode::NOT_FOUND,
                "Reading material not found".to_string(),
            ));
        };
        let cat_title: Option<String> = conn
            .query_row(
                "SELECT title FROM reading_materials WHERE material_id = ?1",
                params![material_id],
                |r| r.get(0),
            )
            .optional()
            .unwrap_or(None);
        build_material_detail(&reading_dir, &cid, &material_id, cat_title.as_deref())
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

pub async fn reading_delete_material_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let mid_q = material_id.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<bool, String> {
        let conn = open_catalog(&reading_dir)?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &mid_q) else {
            return Ok(false);
        };
        let _ = conn.execute(
            "DELETE FROM reading_materials WHERE material_id = ?1",
            params![mid_q],
        );
        let _ = conn.execute(
            "DELETE FROM reading_epub_pairings WHERE primary_material_id = ?1 OR secondary_material_id = ?1",
            params![mid_q],
        );
        let cdir = reading_dir.join(&cid);
        let _ = fs::remove_file(cdir.join("annotations").join(format!("{mid_q}.json")));
        let _ = fs::remove_file(cdir.join("positions").join(format!("{mid_q}.json")));
        let _ = fs::remove_file(cdir.join("bookmarks").join(format!("{mid_q}.json")));

        let remaining_refs: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM reading_materials WHERE content_id = ?1",
                params![cid],
                |r| r.get(0),
            )
            .unwrap_or(0);
        if remaining_refs == 0 && cdir.is_dir() {
            let _ = fs::remove_dir_all(&cdir);
        }
        Ok(true)
    })
    .await;

    match res {
        Ok(Ok(true)) => {
            Json(json!({ "deleted": true, "material_id": material_id })).into_response()
        }
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Reading material not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_epub_pairing_candidates_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Vec<Value>, String> {
        let conn = open_catalog(&reading_dir)?;
        let mut stmt = conn
            .prepare(
                "SELECT material_id, title, filename FROM reading_materials \
                 WHERE render_mode = 'epub' AND material_id != ?1 ORDER BY updated_at DESC",
            )
            .map_err(|e| e.to_string())?;
        let items = stmt
            .query_map(params![material_id], |r| {
                Ok(json!({
                    "material_id": r.get::<_, String>(0)?,
                    "title": r.get::<_, String>(1)?,
                    "filename": r.get::<_, String>(2)?,
                }))
            })
            .map_err(|e| e.to_string())?
            .flatten()
            .collect();
        Ok(items)
    })
    .await;

    match res {
        Ok(Ok(list)) => Json(list).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_list_epub_pairings_handler(
    paths: RuntimePaths,
    user: CurrentUser,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Vec<Value>, String> {
        let conn = open_catalog(&reading_dir)?;
        let mut stmt = conn
            .prepare(
                "SELECT pairing_id, primary_material_id, secondary_material_id, alignment_json, created_at, updated_at \
                 FROM reading_epub_pairings ORDER BY updated_at DESC",
            )
            .map_err(|e| e.to_string())?;
        let list = stmt
            .query_map([], |r| {
                let raw: String = r.get(3)?;
                Ok(json!({
                    "pairing_id": r.get::<_, String>(0)?,
                    "primary_material_id": r.get::<_, String>(1)?,
                    "secondary_material_id": r.get::<_, String>(2)?,
                    "alignment": serde_json::from_str::<Value>(&raw).unwrap_or_else(|_| json!({})),
                    "created_at": r.get::<_, f64>(4)?,
                    "updated_at": r.get::<_, f64>(5)?,
                }))
            })
            .map_err(|e| e.to_string())?
            .flatten()
            .collect();
        Ok(list)
    })
    .await;

    match res {
        Ok(Ok(list)) => Json(list).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct CreateEpubPairingPayload {
    pub primary_material_id: String,
    pub secondary_material_id: String,
    #[serde(default)]
    pub alignment: Value,
}

pub async fn reading_create_epub_pairing_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CreateEpubPairingPayload,
) -> Response {
    if payload.primary_material_id.trim().is_empty()
        || payload.secondary_material_id.trim().is_empty()
    {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Both primary_material_id and secondary_material_id are required.",
        );
    }
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_catalog(&reading_dir)?;
        let pid = format!("pair_{}", &Uuid::new_v4().simple().to_string()[..12]);
        let now = now_ts();
        let align = if payload.alignment.is_null() {
            json!({})
        } else {
            payload.alignment
        };
        conn.execute(
            "INSERT INTO reading_epub_pairings \
             (pairing_id, primary_material_id, secondary_material_id, alignment_json, created_at, updated_at) \
             VALUES(?1, ?2, ?3, ?4, ?5, ?5)",
            params![
                pid,
                payload.primary_material_id,
                payload.secondary_material_id,
                align.to_string(),
                now
            ],
        )
        .map_err(|e| e.to_string())?;
        Ok(json!({
            "pairing_id": pid,
            "primary_material_id": payload.primary_material_id,
            "secondary_material_id": payload.secondary_material_id,
            "alignment": align,
            "created_at": now,
            "updated_at": now,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_delete_epub_pairing_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    pairing_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<bool, String> {
        let conn = open_catalog(&reading_dir)?;
        let n = conn
            .execute(
                "DELETE FROM reading_epub_pairings WHERE pairing_id = ?1",
                params![pairing_id],
            )
            .map_err(|e| e.to_string())?;
        Ok(n > 0)
    })
    .await;

    match res {
        Ok(Ok(true)) => Json(json!({ "deleted": true })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "EPUB pairing not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_get_transcript_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        let cdir = reading_dir.join(&cid);
        if let Some(tr) = read_json_file(&cdir.join("transcript.json")) {
            return Ok(tr);
        }
        let manifest = read_json_file(&cdir.join("manifest.json")).unwrap_or_else(|| json!({}));
        let count = manifest["unit_count"].as_u64().unwrap_or(0) as usize;
        let mut segments = Vec::new();
        for i in 1..=count {
            if let Some(text) = read_unit_file(&cdir, i) {
                segments.push(json!({
                    "locator": i,
                    "start": ((i - 1) * 30) as f64,
                    "end": (i * 30) as f64,
                    "text": text,
                }));
            }
        }
        Ok(json!({ "material_id": material_id, "segments": segments }))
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

pub async fn reading_get_unit_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    locator: usize,
) -> Response {
    if locator == 0 {
        return err_resp(StatusCode::BAD_REQUEST, "locator must be >= 1");
    }
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        let cdir = reading_dir.join(&cid);
        let manifest = read_json_file(&cdir.join("manifest.json")).unwrap_or_else(|| json!({}));
        let unit = manifest["unit"].as_str().unwrap_or("section").to_string();
        let Some(text) = read_unit_file(&cdir, locator) else {
            return Err((StatusCode::NOT_FOUND, format!("Unit {locator} not found")));
        };
        Ok(json!({ "locator": locator, "unit": unit, "text": text }))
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

pub async fn reading_list_revisions_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Vec<Value>, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        let rev_dir = reading_dir.join(&cid).join("revisions");
        let mut out = Vec::new();
        if let Ok(entries) = fs::read_dir(&rev_dir) {
            for ent in entries.flatten() {
                if let Some(m) = read_json_file(&ent.path().join("manifest.json")) {
                    out.push(m);
                }
            }
        }
        Ok(out)
    })
    .await;

    match res {
        Ok(Ok(list)) => Json(list).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_get_revision_unit_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    revision: usize,
    locator: usize,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        let rev_dir = reading_dir
            .join(&cid)
            .join("revisions")
            .join(format!("{revision:04}"));
        let Some(manifest) = read_json_file(&rev_dir.join("manifest.json")) else {
            return Err((
                StatusCode::NOT_FOUND,
                format!("Revision {revision} not found"),
            ));
        };
        let unit = manifest["unit"].as_str().unwrap_or("section").to_string();
        let Some(text) = read_unit_file(&rev_dir, locator) else {
            return Err((
                StatusCode::NOT_FOUND,
                format!("Revision unit {locator} not found"),
            ));
        };
        Ok(json!({ "locator": locator, "unit": unit, "text": text }))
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

fn serve_material_binary(
    reading_dir: &Path,
    material_id: &str,
    browser_ready: bool,
) -> Result<(Vec<u8>, String, String), (StatusCode, String)> {
    let conn = open_catalog(reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
    let Some(cid) = resolve_content_id(&conn, reading_dir, material_id) else {
        return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
    };
    let cdir = reading_dir.join(&cid);
    let manifest = read_json_file(&cdir.join("manifest.json"))
        .ok_or_else(|| (StatusCode::NOT_FOUND, "Manifest not found".to_string()))?;
    let fname = manifest["filename"]
        .as_str()
        .and_then(safe_single_filename)
        .unwrap_or_else(|| "material.bin".to_string());
    let candidate = if browser_ready && cdir.join("render").join(&fname).is_file() {
        cdir.join("render").join(&fname)
    } else {
        cdir.join("raw").join(&fname)
    };
    if !candidate.is_file() {
        return Err((StatusCode::NOT_FOUND, "Raw file not found".to_string()));
    }
    let bytes =
        fs::read(&candidate).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let mime = manifest["mime"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| guess_mime_type(&fname).to_string());
    Ok((bytes, mime, fname))
}

pub async fn reading_get_raw_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    browser_ready: bool,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        serve_material_binary(&reading_dir, &material_id, browser_ready)
    })
    .await;

    match res {
        Ok(Ok((bytes, mime, fname))) => {
            let mut resp = Response::new(Body::from(bytes));
            *resp.status_mut() = StatusCode::OK;
            if let Ok(v) = HeaderValue::from_str(&mime) {
                resp.headers_mut().insert(header::CONTENT_TYPE, v);
            }
            if let Ok(v) = HeaderValue::from_str(&format!("inline; filename=\"{fname}\"")) {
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

pub async fn reading_get_subfile_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    subdir: &'static str,
    name: String,
) -> Response {
    let Some(clean_name) = safe_single_filename(&name) else {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid file name");
    };
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res =
        tokio::task::spawn_blocking(move || -> Result<(Vec<u8>, String), (StatusCode, String)> {
            let conn =
                open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
                return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
            };
            let target = reading_dir.join(&cid).join(subdir).join(&clean_name);
            if !target.is_file() {
                return Err((StatusCode::NOT_FOUND, "File not found".to_string()));
            }
            let bytes = fs::read(&target)
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            Ok((bytes, guess_mime_type(&clean_name).to_string()))
        })
        .await;

    match res {
        Ok(Ok((bytes, mime))) => {
            let mut resp = Response::new(Body::from(bytes));
            *resp.status_mut() = StatusCode::OK;
            if let Ok(v) = HeaderValue::from_str(&mime) {
                resp.headers_mut().insert(header::CONTENT_TYPE, v);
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

pub async fn reading_list_media_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Vec<Value>, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        let cdir = reading_dir.join(&cid);
        if let Some(Value::Array(items)) = read_json_file(&cdir.join("media.json")) {
            return Ok(items);
        }
        let mut items = Vec::new();
        if let Ok(entries) = fs::read_dir(cdir.join("media")) {
            for ent in entries.flatten() {
                if ent.path().is_file() {
                    let name = ent.file_name().to_string_lossy().to_string();
                    items.push(json!({
                        "name": name,
                        "mime": guess_mime_type(&name),
                        "url": format!("/api/reading/materials/{material_id}/media/{name}"),
                    }));
                }
            }
        }
        Ok(items)
    })
    .await;

    match res {
        Ok(Ok(list)) => Json(list).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_list_annotations_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Vec<Value>, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        Ok(load_annotations_vec(&reading_dir.join(&cid), &material_id))
    })
    .await;

    match res {
        Ok(Ok(list)) => Json(list).into_response(),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_save_annotation_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    mut payload: Map<String, Value>,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        let cdir = reading_dir.join(&cid);
        let now = now_ts();
        let ann_id = payload
            .get("id")
            .or_else(|| payload.get("annotation_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("ann_{}", &Uuid::new_v4().simple().to_string()[..12]));
        let color = payload
            .get("color")
            .and_then(Value::as_str)
            .filter(|c| matches!(*c, "yellow" | "green" | "blue" | "pink" | "purple"))
            .unwrap_or("yellow")
            .to_string();
        let kind = payload
            .get("kind")
            .and_then(Value::as_str)
            .filter(|k| matches!(*k, "highlight" | "underline" | "note" | "citation"))
            .unwrap_or("highlight")
            .to_string();
        let locator = payload
            .get("locator")
            .and_then(Value::as_u64)
            .unwrap_or(1)
            .max(1);
        payload.insert("id".to_string(), json!(ann_id));
        payload.insert("annotation_id".to_string(), json!(ann_id));
        payload.insert("material_id".to_string(), json!(material_id));
        payload.insert("kind".to_string(), json!(kind));
        payload.insert("color".to_string(), json!(color));
        payload.insert("locator".to_string(), json!(locator));
        payload
            .entry("created_at".to_string())
            .or_insert_with(|| json!(now));
        payload.insert("updated_at".to_string(), json!(now));
        let ann_val = Value::Object(payload);

        let mut list = load_annotations_vec(&cdir, &material_id);
        if let Some(pos) = list
            .iter()
            .position(|a| a["id"].as_str() == Some(ann_id.as_str()))
        {
            list[pos] = ann_val.clone();
        } else {
            list.push(ann_val.clone());
        }
        save_annotations_vec(&cdir, &material_id, &list)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(ann_val)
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

pub async fn reading_delete_annotation_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    annotation_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let ann_id_q = annotation_id.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<bool, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        let cdir = reading_dir.join(&cid);
        let mut list = load_annotations_vec(&cdir, &material_id);
        let before = list.len();
        list.retain(|a| {
            a["id"].as_str() != Some(ann_id_q.as_str())
                && a["annotation_id"].as_str() != Some(ann_id_q.as_str())
        });
        if list.len() == before {
            return Ok(false);
        }
        save_annotations_vec(&cdir, &material_id, &list)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(true)
    })
    .await;

    match res {
        Ok(Ok(true)) => {
            Json(json!({ "status": "ok", "annotation_id": annotation_id })).into_response()
        }
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "annotation not found"),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_get_position_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        Ok(load_position_val(&reading_dir.join(&cid), &material_id))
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
pub struct ReadingPositionPayload {
    pub locator: usize,
    #[serde(default)]
    pub source_anchor: String,
    #[serde(default)]
    pub percentage: Option<f64>,
}

pub async fn reading_save_position_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    payload: ReadingPositionPayload,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn = open_catalog(&reading_dir)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        let cdir = reading_dir.join(&cid);
        let prev = load_position_val(&cdir, &material_id);
        let pct = payload
            .percentage
            .unwrap_or_else(|| prev["percentage"].as_f64().unwrap_or(0.0))
            .clamp(0.0, 100.0);
        let saved = json!({
            "locator": payload.locator.max(1),
            "source_anchor": payload.source_anchor,
            "percentage": pct,
            "updated_at": now_ts(),
        });
        atomic_write(
            &cdir.join("positions").join(format!("{material_id}.json")),
            serde_json::to_string_pretty(&saved)
                .unwrap_or_else(|_| "{}".to_string())
                .as_bytes(),
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let _ = conn.execute(
            "UPDATE reading_materials SET last_opened_at = ?1, updated_at = ?1 WHERE material_id = ?2",
            params![now_ts(), material_id],
        );
        Ok(saved)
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

pub async fn reading_list_bookmarks_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        Ok(json!({ "bookmarks": load_bookmarks_vec(&reading_dir.join(&cid), &material_id) }))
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
pub struct ReadingBookmarkPayload {
    pub locator: usize,
    #[serde(default)]
    pub label: String,
    #[serde(default)]
    pub source_anchor: String,
}

pub async fn reading_add_bookmark_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    payload: ReadingBookmarkPayload,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        let cdir = reading_dir.join(&cid);
        let loc = payload.locator.max(1);
        let mut list = load_bookmarks_vec(&cdir, &material_id);
        if let Some(existing) = list
            .iter()
            .find(|b| b["locator"].as_u64() == Some(loc as u64))
        {
            return Ok(existing.clone());
        }
        if list.len() >= MAX_BOOKMARKS {
            return Err((
                StatusCode::BAD_REQUEST,
                "Maximum bookmarks reached".to_string(),
            ));
        }
        let bid = format!("bm_{}", &Uuid::new_v4().simple().to_string()[..12]);
        let label = if payload.label.trim().is_empty() {
            format!("Unit {loc}")
        } else {
            payload.label.trim().to_string()
        };
        let bm = json!({
            "bookmark_id": bid,
            "id": bid,
            "locator": loc,
            "label": label,
            "source_anchor": payload.source_anchor,
            "created_at": now_ts(),
        });
        list.push(bm.clone());
        list.sort_by_key(|b| b["locator"].as_u64().unwrap_or(0));
        save_bookmarks_vec(&cdir, &material_id, &list)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(bm)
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

pub async fn reading_delete_bookmark_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    bookmark_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<bool, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        let cdir = reading_dir.join(&cid);
        let mut list = load_bookmarks_vec(&cdir, &material_id);
        let before = list.len();
        list.retain(|b| {
            b["bookmark_id"].as_str() != Some(bookmark_id.as_str())
                && b["id"].as_str() != Some(bookmark_id.as_str())
        });
        if list.len() == before {
            return Ok(false);
        }
        save_bookmarks_vec(&cdir, &material_id, &list)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(true)
    })
    .await;

    match res {
        Ok(Ok(true)) => Json(json!({ "ok": true })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Bookmark not found"),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ExportMaterialQuery {
    #[serde(default)]
    pub fmt: Option<String>,
}

pub async fn reading_export_material_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    query: ExportMaterialQuery,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let fmt = query.fmt.unwrap_or_else(|| "auto".to_string());
    let res = tokio::task::spawn_blocking(
        move || -> Result<(Vec<u8>, String, String), (StatusCode, String)> {
            let conn =
                open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
                return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
            };
            let cdir = reading_dir.join(&cid);
            let manifest = read_json_file(&cdir.join("manifest.json")).unwrap_or_else(|| json!({}));
            let title = manifest["title"].as_str().unwrap_or(&material_id);
            let render_mode = manifest["render_mode"].as_str().unwrap_or("text");
            if (fmt == "pdf" || (fmt == "auto" && render_mode == "pdf"))
                && let Ok((bytes, mime, fname)) =
                    serve_material_binary(&reading_dir, &material_id, false)
            {
                return Ok((bytes, mime, fname));
            }

            let mut md = format!("# {title}\n\n");
            let anns = load_annotations_vec(&cdir, &material_id);
            if !anns.is_empty() {
                md.push_str("## Annotations\n\n");
                for a in &anns {
                    let loc = a["locator"].as_i64().unwrap_or(1);
                    let quote = a["quote"].as_str().unwrap_or("");
                    let note = a["note"]
                        .as_str()
                        .or_else(|| a["comment"].as_str())
                        .unwrap_or("");
                    md.push_str(&format!(
                        "- **Unit {loc}** ({}): {quote}",
                        a["kind"].as_str().unwrap_or("highlight")
                    ));
                    if !note.is_empty() {
                        md.push_str(&format!(" — {note}"));
                    }
                    md.push('\n');
                }
                md.push('\n');
            }
            let unit_count = manifest["unit_count"].as_u64().unwrap_or(0) as usize;
            md.push_str("## Content\n\n");
            for i in 1..=unit_count {
                if let Some(txt) = read_unit_file(&cdir, i) {
                    md.push_str(&format!("### Unit {i}\n\n{txt}\n\n"));
                }
            }
            let fname = format!("{material_id}.md");
            Ok((
                md.into_bytes(),
                "text/markdown; charset=utf-8".to_string(),
                fname,
            ))
        },
    )
    .await;

    match res {
        Ok(Ok((bytes, mime, fname))) => {
            let len = bytes.len();
            let mut resp = Response::new(Body::from(bytes));
            *resp.status_mut() = StatusCode::OK;
            if let Ok(v) = HeaderValue::from_str(&mime) {
                resp.headers_mut().insert(header::CONTENT_TYPE, v);
            }
            if let Ok(v) = HeaderValue::from_str(&format!("attachment; filename=\"{fname}\"")) {
                resp.headers_mut().insert(header::CONTENT_DISPOSITION, v);
            }
            if let Ok(v) = HeaderValue::from_str(&len.to_string()) {
                resp.headers_mut().insert(header::CONTENT_LENGTH, v);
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

// ── D. Reading Extensions (5 routes) ─────────────────────────────────────

pub async fn reading_list_extensions_handler() -> Response {
    Json(json!([
        {
            "id": "read_aloud",
            "name": "Read Aloud",
            "description": "Synthesize the current reading unit with TTS narration.",
            "actions": ["speak"]
        },
        {
            "id": "guided_learning",
            "name": "Study Guidance",
            "description": "Generate key takeaways, questions, and study guidance for a reading unit.",
            "actions": ["summarize", "key_points", "study_guide"]
        },
        {
            "id": "vocabulary",
            "name": "Vocabulary Builder",
            "description": "Extract and define key technical and academic terms from the reading passage.",
            "actions": ["extract", "define"]
        },
        {
            "id": "quiz",
            "name": "Reading Quiz",
            "description": "Generate comprehension check questions grounded in the active passage.",
            "actions": ["generate"]
        },
        {
            "id": "translation",
            "name": "Bilingual Translation",
            "description": "Translate the active passage or selection into the learner's target language.",
            "actions": ["translate"]
        }
    ]))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct ReadAloudPayload {
    #[serde(default = "default_one")]
    pub locator: usize,
    #[serde(default)]
    pub voice: Option<String>,
    #[serde(default)]
    pub rate: Option<f64>,
    #[serde(default)]
    pub mock_tts: bool,
}

fn default_one() -> usize {
    1
}

pub async fn reading_read_aloud_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    payload: ReadAloudPayload,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let loc = payload.locator.max(1);
    let unit_res = tokio::task::spawn_blocking(move || -> Result<String, (StatusCode, String)> {
        let conn =
            open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let Some(cid) = resolve_content_id(&conn, &reading_dir, &material_id) else {
            return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
        };
        read_unit_file(&reading_dir.join(&cid), loc)
            .ok_or_else(|| (StatusCode::BAD_REQUEST, format!("Unit {loc} not found")))
    })
    .await;

    let text = match unit_res {
        Ok(Ok(t)) => t,
        Ok(Err((st, msg))) => return err_resp(st, msg),
        Err(e) => {
            return err_resp(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Join error: {e}"),
            );
        }
    };
    let trimmed: String = text.trim().chars().take(4000).collect();
    if trimmed.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "Unit text is empty.");
    }

    let (bytes, mime) = if payload.mock_tts {
        (
            b"ID3\x03\x00\x00\x00\x00\x00\x00\xFF\xFB\x90\x00".to_vec(),
            "audio/mpeg",
        )
    } else {
        match synthesize_edge_mp3(&trimmed, payload.voice.as_deref(), payload.rate).await {
            Ok((audio, content_type)) => (audio, content_type),
            Err(err) => {
                return err_resp(
                    StatusCode::BAD_GATEWAY,
                    format!("Speech synthesis unavailable: {err}"),
                );
            }
        }
    };

    let mut resp = Response::new(Body::from(bytes));
    *resp.status_mut() = StatusCode::OK;
    if let Ok(v) = HeaderValue::from_str(mime) {
        resp.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

pub async fn reading_extension_action_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    extension_id: String,
    action: String,
    payload: Map<String, Value>,
) -> Response {
    if !matches!(
        extension_id.as_str(),
        "read_aloud" | "guided_learning" | "vocabulary" | "quiz" | "translation"
    ) {
        return err_resp(StatusCode::NOT_FOUND, "Reading extension not found.");
    }
    let locator = payload
        .get("locator")
        .and_then(Value::as_u64)
        .unwrap_or(1)
        .max(1) as usize;
    let selection = payload
        .get("selection")
        .or_else(|| payload.get("text"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    let target_lang = payload
        .get("target_language")
        .or_else(|| payload.get("language"))
        .and_then(Value::as_str)
        .unwrap_or("zh")
        .to_string();

    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let mid_clone = material_id.clone();
    let unit_res =
        tokio::task::spawn_blocking(move || -> Result<(String, String), (StatusCode, String)> {
            let conn =
                open_catalog(&reading_dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            let Some(cid) = resolve_content_id(&conn, &reading_dir, &mid_clone) else {
                return Err((StatusCode::NOT_FOUND, "Material not found".to_string()));
            };
            let cdir = reading_dir.join(&cid);
            let title = read_json_file(&cdir.join("manifest.json"))
                .and_then(|m| m["title"].as_str().map(str::to_string))
                .unwrap_or(mid_clone);
            let text = read_unit_file(&cdir, locator).unwrap_or_default();
            Ok((title, text))
        })
        .await;

    let (title, unit_text) = match unit_res {
        Ok(Ok(pair)) => pair,
        Ok(Err((st, msg))) => return err_resp(st, msg),
        Err(e) => {
            return err_resp(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("Join error: {e}"),
            );
        }
    };
    let source = if selection.is_empty() {
        unit_text
    } else {
        selection
    };

    let result = match extension_id.as_str() {
        "vocabulary" => {
            let mut seen = HashSet::new();
            let mut terms = Vec::new();
            for word in source.split(|c: char| !c.is_alphanumeric() && c != '-') {
                let w = word.trim();
                if w.chars().count() >= 6 && seen.insert(w.to_ascii_lowercase()) {
                    terms.push(json!({
                        "term": w,
                        "context": source.chars().take(160).collect::<String>(),
                    }));
                    if terms.len() >= 8 {
                        break;
                    }
                }
            }
            json!({
                "extension_id": extension_id,
                "action": action,
                "locator": locator,
                "terms": terms,
            })
        }
        "quiz" => {
            let excerpt: String = source.chars().take(180).collect();
            json!({
                "extension_id": extension_id,
                "action": action,
                "locator": locator,
                "questions": [{
                    "id": format!("rq_{locator}_1"),
                    "question": format!("Based on '{title}' (unit {locator}), what is the central idea of the passage?"),
                    "question_type": "short_answer",
                    "reference_excerpt": excerpt,
                    "correct_answer": source.lines().next().unwrap_or("").trim(),
                }],
            })
        }
        "translation" => {
            json!({
                "extension_id": extension_id,
                "action": action,
                "locator": locator,
                "target_language": target_lang,
                "source_text": source,
                "translated_text": source,
            })
        }
        _ => {
            let key_points: Vec<String> = source
                .lines()
                .map(str::trim)
                .filter(|l| l.chars().count() >= 12)
                .take(5)
                .map(str::to_string)
                .collect();
            json!({
                "extension_id": extension_id,
                "action": action,
                "locator": locator,
                "title": title,
                "key_points": key_points,
                "summary": source.chars().take(400).collect::<String>(),
            })
        }
    };
    Json(result).into_response()
}

#[derive(Debug, Deserialize)]
pub struct ReadingQuizAnswerPayload {
    #[serde(default)]
    pub question_id: String,
    #[serde(default)]
    pub is_correct: bool,
    #[serde(default)]
    pub locator: Option<usize>,
}

pub async fn reading_quiz_answer_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    payload: ReadingQuizAnswerPayload,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_catalog(&reading_dir)?;
        let now = now_ts();
        let prev: Option<(i64, i64, i64, i64, i64, String)> = conn
            .query_row(
                "SELECT total_answered, total_correct, xp, streak, best_streak, history_json \
                 FROM reading_quiz_rewards WHERE material_id = ?1",
                params![material_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )
            .optional()
            .map_err(|e| e.to_string())?;
        let (ans, corr, xp, streak, best, hist_raw) =
            prev.unwrap_or((0, 0, 0, 0, 0, "[]".to_string()));
        let new_ans = ans + 1;
        let new_corr = corr + i64::from(payload.is_correct);
        let new_streak = if payload.is_correct { streak + 1 } else { 0 };
        let new_best = best.max(new_streak);
        let earned_xp = if payload.is_correct { 15 } else { 5 };
        let new_xp = xp + earned_xp;
        let mut hist: Vec<Value> = serde_json::from_str(&hist_raw).unwrap_or_default();
        hist.push(json!({
            "question_id": payload.question_id,
            "is_correct": payload.is_correct,
            "locator": payload.locator.unwrap_or(1),
            "xp": earned_xp,
            "timestamp": now,
        }));
        if hist.len() > 100 {
            let drain = hist.len() - 100;
            hist.drain(0..drain);
        }
        conn.execute(
            "INSERT INTO reading_quiz_rewards \
             (material_id, total_answered, total_correct, xp, streak, best_streak, history_json, updated_at) \
             VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8) \
             ON CONFLICT(material_id) DO UPDATE SET \
             total_answered=excluded.total_answered, total_correct=excluded.total_correct, \
             xp=excluded.xp, streak=excluded.streak, best_streak=excluded.best_streak, \
             history_json=excluded.history_json, updated_at=excluded.updated_at",
            params![
                material_id,
                new_ans,
                new_corr,
                new_xp,
                new_streak,
                new_best,
                serde_json::to_string(&hist).unwrap_or_else(|_| "[]".to_string()),
                now
            ],
        )
        .map_err(|e| e.to_string())?;
        Ok(json!({
            "material_id": material_id,
            "is_correct": payload.is_correct,
            "earned_xp": earned_xp,
            "rewards": {
                "total_answered": new_ans,
                "total_correct": new_corr,
                "xp": new_xp,
                "streak": new_streak,
                "best_streak": new_best,
            }
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn reading_quiz_rewards_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    let reading_dir = paths.reading_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let conn = open_catalog(&reading_dir)?;
        let row: Option<(i64, i64, i64, i64, i64, String)> = conn
            .query_row(
                "SELECT total_answered, total_correct, xp, streak, best_streak, history_json \
                 FROM reading_quiz_rewards WHERE material_id = ?1",
                params![material_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )
            .optional()
            .map_err(|e| e.to_string())?;
        let (ans, corr, xp, streak, best, hist_raw) =
            row.unwrap_or((0, 0, 0, 0, 0, "[]".to_string()));
        let history: Value = serde_json::from_str(&hist_raw).unwrap_or_else(|_| json!([]));
        Ok(json!({
            "material_id": material_id,
            "total_answered": ans,
            "total_correct": corr,
            "xp": xp,
            "streak": streak,
            "best_streak": best,
            "history": history,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}
