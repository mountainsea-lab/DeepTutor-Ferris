//! Phase 5A native File Delivery, Persistent File Library, Creations, and Workspace File Manager routes.
//!
//! Routes handled natively (22 routes):
//! - Outputs delivery:
//!   - `GET/HEAD /files/outputs/{*output_path}`
//! - Chat attachments delivery:
//!   - `GET/HEAD /files/attachments/{session_id}/{attachment_id}/{*filename}`
//! - Persistent File Library (`<workspace_root>/user/workspace/library/file_library.db` + `files/`):
//!   - `GET /files/library/` (list active entries newest-first)
//!   - `POST /files/library/` (multipart upload with SHA-256 deduplication)
//!   - `GET /files/library/search` (case-insensitive substring filename search)
//!   - `GET /files/library/{file_id}` (get single entry including soft-deleted)
//!   - `GET/HEAD /files/library/{file_id}/download` (immutable binary download)
//!   - `DELETE /files/library/{file_id}` (soft-delete)
//!   - `POST /files/library/{file_id}/restore` (restore with 409 SHA-256 conflict check)
//! - Creation drafts review & publish:
//!   - `GET /api/creations/drafts/{draft_id}`
//!   - `POST /api/creations/drafts/{draft_id}/approve`
//! - Admin Workspace File Manager (`/api/settings/workspace/files*`):
//!   - `GET /api/settings/workspace/files`
//!   - `GET /api/settings/workspace/files/grant`
//!   - `POST /api/settings/workspace/files/grant`
//!   - `DELETE /api/settings/workspace/files/grant`
//!   - `POST /api/settings/workspace/files/folders`
//!   - `POST /api/settings/workspace/files/upload`
//!   - `PATCH /api/settings/workspace/files/rename`
//!   - `DELETE /api/settings/workspace/files`
//!   - `GET /api/settings/workspace/files/trash`
//!   - `POST /api/settings/workspace/files/restore`
//!   - `GET /api/settings/workspace/files/preview`

use std::collections::BTreeMap;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::Multipart;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

const SANDBOXED_PAGE_CSP: &str = "sandbox allow-scripts allow-popups";
const MAX_WORKSPACE_UPLOAD_BYTES: usize = 50 * 1024 * 1024;
const MAX_PREVIEW_BYTES: usize = 512 * 1024;

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn unix_secs_f64() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

pub fn guess_mime_type(filename: &str) -> &'static str {
    let ext = Path::new(filename)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .unwrap_or_default();
    match ext.as_str() {
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "html" | "htm" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" => "application/javascript; charset=utf-8",
        "json" => "application/json; charset=utf-8",
        "md" | "markdown" => "text/markdown; charset=utf-8",
        "txt" | "log" | "csv" | "yaml" | "yml" | "toml" => "text/plain; charset=utf-8",
        "xml" => "application/xml; charset=utf-8",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" => "audio/ogg",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "epub" => "application/epub+zip",
        "zip" => "application/zip",
        _ => "application/octet-stream",
    }
}

/// Normalize a caller-supplied relative path and reject any traversal (`..`, root, prefix).
fn safe_relative_path(raw: &str) -> Option<PathBuf> {
    let normalized = raw.trim().replace('\\', "/");
    let trimmed = normalized.trim_start_matches('/');
    if trimmed.is_empty() || trimmed == "." {
        return Some(PathBuf::new());
    }
    let mut out = PathBuf::new();
    for comp in Path::new(trimmed).components() {
        match comp {
            Component::Normal(seg) => {
                let s = seg.to_string_lossy();
                if s.is_empty() || s.contains('\0') {
                    return None;
                }
                out.push(seg);
            }
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    Some(out)
}

fn safe_single_segment(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed == "."
        || trimmed == ".."
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains('\0')
    {
        return None;
    }
    Some(trimmed.to_string())
}

fn confined_existing_file(root: &Path, rel: &Path) -> Option<PathBuf> {
    if !root.is_dir() {
        return None;
    }
    let canon_root = fs::canonicalize(root).ok()?;
    let candidate = canon_root.join(rel);
    let canon_file = fs::canonicalize(&candidate).ok()?;
    if !canon_file.starts_with(&canon_root) || !canon_file.is_file() {
        return None;
    }
    Some(canon_file)
}

fn sanitize_header_filename(name: &str) -> String {
    let cleaned: String = name
        .chars()
        .filter(|&c| c != '"' && c != '\r' && c != '\n' && c != '\\')
        .collect();
    if cleaned.is_empty() {
        "download".to_string()
    } else {
        cleaned
    }
}

// ── 1. Generated Outputs Delivery (`GET/HEAD /files/outputs/{*path}`) ────

pub async fn serve_output_file_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    output_path: String,
    head_only: bool,
) -> Response {
    let Some(rel) = safe_relative_path(&output_path).filter(|p| !p.as_os_str().is_empty()) else {
        return err_resp(StatusCode::NOT_FOUND, "Output not found");
    };
    let ws_root = paths.user_workspace_root(&user.id, user.is_admin());
    let candidates = vec![
        ws_root.join("user").join("outputs"),
        ws_root.join("user").join("workspace").join("outputs"),
        ws_root.join("outputs"),
    ];

    let res = tokio::task::spawn_blocking(move || -> Option<(PathBuf, Vec<u8>)> {
        for base in candidates {
            if let Some(found) = confined_existing_file(&base, &rel) {
                let bytes = if head_only {
                    Vec::new()
                } else {
                    fs::read(&found).ok()?
                };
                return Some((found, bytes));
            }
        }
        None
    })
    .await;

    match res {
        Ok(Some((path, bytes))) => {
            let name = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("output");
            let mime = guess_mime_type(name);
            let is_video_lesson_html = path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("html"))
                && path
                    .components()
                    .any(|c| c.as_os_str().to_string_lossy() == "video_lesson");
            let len = if head_only {
                fs::metadata(&path).map(|m| m.len()).unwrap_or(0)
            } else {
                bytes.len() as u64
            };

            let mut resp = Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, mime)
                .header(header::CONTENT_LENGTH, len.to_string())
                .header("x-content-type-options", "nosniff")
                .body(if head_only {
                    Body::empty()
                } else {
                    Body::from(bytes)
                })
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
            if is_video_lesson_html {
                resp.headers_mut().insert(
                    header::CONTENT_SECURITY_POLICY,
                    HeaderValue::from_static(SANDBOXED_PAGE_CSP),
                );
            }
            resp
        }
        Ok(None) => err_resp(StatusCode::NOT_FOUND, "Output not found"),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 2. Chat Attachment Delivery (`GET/HEAD /files/attachments/...`) ──────

pub async fn serve_attachment_file_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    session_id: String,
    attachment_id: String,
    filename: String,
    head_only: bool,
) -> Response {
    let Some(sid) = safe_single_segment(&session_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Attachment not found");
    };
    let Some(aid) = safe_single_segment(&attachment_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Attachment not found");
    };
    let Some(rel_name) = safe_relative_path(&filename).filter(|p| !p.as_os_str().is_empty()) else {
        return err_resp(StatusCode::NOT_FOUND, "Attachment not found");
    };

    let ws_root = paths.user_workspace_root(&user.id, user.is_admin());
    let base_dirs = vec![
        ws_root.join("user").join("attachments"),
        ws_root.join("user").join("workspace").join("attachments"),
    ];
    let rel_target = PathBuf::from(&sid).join(&aid).join(&rel_name);

    let res = tokio::task::spawn_blocking(move || -> Option<(PathBuf, Vec<u8>)> {
        for base in base_dirs {
            if let Some(found) = confined_existing_file(&base, &rel_target) {
                let bytes = if head_only {
                    Vec::new()
                } else {
                    fs::read(&found).ok()?
                };
                return Some((found, bytes));
            }
        }
        None
    })
    .await;

    match res {
        Ok(Some((path, bytes))) => {
            let fname = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("attachment");
            let mime = guess_mime_type(fname);
            let safe_name = sanitize_header_filename(fname);
            let len = if head_only {
                fs::metadata(&path).map(|m| m.len()).unwrap_or(0)
            } else {
                bytes.len() as u64
            };
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, mime)
                .header(header::CONTENT_LENGTH, len.to_string())
                .header(
                    header::CONTENT_DISPOSITION,
                    format!("inline; filename=\"{safe_name}\""),
                )
                .header(header::CACHE_CONTROL, "private, max-age=0, must-revalidate")
                .header("x-content-type-options", "nosniff")
                .body(if head_only {
                    Body::empty()
                } else {
                    Body::from(bytes)
                })
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Ok(None) => err_resp(StatusCode::NOT_FOUND, "Attachment not found"),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 3. Persistent File Library (`file_library.db` + SHA-256 dedup) ───────

#[derive(Debug, Clone, Serialize)]
struct FileLibraryEntry {
    id: String,
    sha256: String,
    filename: String,
    mime_type: String,
    size_bytes: i64,
    library_path: String,
    created_at: f64,
    updated_at: f64,
    is_deleted: bool,
    deleted_at: Option<f64>,
}

fn library_dirs(paths: &RuntimePaths, user: &CurrentUser) -> (PathBuf, PathBuf) {
    let base = paths
        .user_workspace_root(&user.id, user.is_admin())
        .join("user")
        .join("workspace")
        .join("library");
    (base.join("file_library.db"), base.join("files"))
}

fn open_file_library_db(db_path: &Path) -> Result<Connection, String> {
    if let Some(parent) = db_path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Failed to create library dir: {e}"))?;
    }
    let conn =
        Connection::open(db_path).map_err(|e| format!("Failed to open file_library.db: {e}"))?;
    conn.busy_timeout(Duration::from_secs(30))
        .map_err(|e| e.to_string())?;
    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS library_files (
            id TEXT PRIMARY KEY,
            sha256 TEXT NOT NULL,
            filename TEXT NOT NULL,
            mime_type TEXT NOT NULL DEFAULT '',
            size_bytes INTEGER NOT NULL DEFAULT 0,
            library_path TEXT NOT NULL,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            is_deleted INTEGER NOT NULL DEFAULT 0,
            deleted_at REAL
        );
        CREATE UNIQUE INDEX IF NOT EXISTS idx_library_active_sha256
            ON library_files(sha256) WHERE is_deleted = 0;
        "#,
    )
    .map_err(|e| format!("file_library schema error: {e}"))?;
    Ok(conn)
}

fn row_to_library_entry(row: &rusqlite::Row<'_>) -> rusqlite::Result<FileLibraryEntry> {
    Ok(FileLibraryEntry {
        id: row.get(0)?,
        sha256: row.get(1)?,
        filename: row.get(2)?,
        mime_type: row.get(3)?,
        size_bytes: row.get(4)?,
        library_path: row.get(5)?,
        created_at: row.get(6)?,
        updated_at: row.get(7)?,
        is_deleted: row.get::<_, i64>(8)? != 0,
        deleted_at: row.get(9)?,
    })
}

const LIBRARY_SELECT: &str = "SELECT id, sha256, filename, mime_type, size_bytes, library_path, \
    created_at, updated_at, is_deleted, deleted_at FROM library_files";

#[derive(Debug, Default, Deserialize)]
pub struct LibraryListQuery {
    pub limit: Option<usize>,
    pub offset: Option<usize>,
}

pub async fn file_library_list_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: LibraryListQuery,
) -> Response {
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let offset = query.offset.unwrap_or(0);
    let (db_path, _) = library_dirs(&paths, &user);
    let res = tokio::task::spawn_blocking(move || -> Result<Vec<FileLibraryEntry>, String> {
        let conn = open_file_library_db(&db_path)?;
        let sql = format!(
            "{LIBRARY_SELECT} WHERE is_deleted = 0 ORDER BY created_at DESC LIMIT ?1 OFFSET ?2"
        );
        let mut stmt = conn.prepare(&sql).map_err(|e| e.to_string())?;
        let rows = stmt
            .query_map(params![limit as i64, offset as i64], row_to_library_entry)
            .map_err(|e| e.to_string())?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| e.to_string())?;
        Ok(rows)
    })
    .await;

    match res {
        Ok(Ok(rows)) => Json(rows).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn file_library_upload_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    mut multipart: Multipart,
) -> Response {
    let mut filename: Option<String> = None;
    let mut mime_type = String::new();
    let mut file_bytes: Option<Vec<u8>> = None;

    while let Ok(Some(field)) = multipart.next_field().await {
        let name = field.name().unwrap_or("").to_string();
        match name.as_str() {
            "filename" => {
                if let Ok(txt) = field.text().await {
                    let trimmed = txt.trim().to_string();
                    if !trimmed.is_empty() {
                        filename = Some(trimmed);
                    }
                }
            }
            "mime_type" => {
                if let Ok(txt) = field.text().await {
                    mime_type = txt.trim().to_string();
                }
            }
            "file" => {
                if filename.is_none()
                    && let Some(fnm) = field.file_name()
                {
                    filename = Some(fnm.to_string());
                }
                if mime_type.is_empty()
                    && let Some(ct) = field.content_type()
                {
                    mime_type = ct.to_string();
                }
                match field.bytes().await {
                    Ok(bytes) => {
                        if bytes.len() > MAX_WORKSPACE_UPLOAD_BYTES {
                            return err_resp(
                                StatusCode::PAYLOAD_TOO_LARGE,
                                "File exceeds 50 MB upload limit.",
                            );
                        }
                        file_bytes = Some(bytes.to_vec());
                    }
                    Err(e) => {
                        return err_resp(
                            StatusCode::BAD_REQUEST,
                            format!("Failed to read uploaded file: {e}"),
                        );
                    }
                }
            }
            _ => {}
        }
    }

    let Some(bytes) = file_bytes else {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Missing 'file' field.");
    };
    let final_filename = filename
        .as_deref()
        .and_then(|f| Path::new(f).file_name())
        .and_then(|n| n.to_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("unnamed.bin")
        .to_string();
    let final_mime = if mime_type.is_empty() {
        guess_mime_type(&final_filename).to_string()
    } else {
        mime_type
    };
    let (db_path, files_root) = library_dirs(&paths, &user);

    let res = tokio::task::spawn_blocking(move || -> Result<FileLibraryEntry, String> {
        let conn = open_file_library_db(&db_path)?;
        let digest = sha256_hex(&bytes);
        let existing: Option<FileLibraryEntry> = conn
            .query_row(
                &format!("{LIBRARY_SELECT} WHERE sha256 = ?1 AND is_deleted = 0 LIMIT 1"),
                params![digest],
                row_to_library_entry,
            )
            .optional()
            .map_err(|e| e.to_string())?;
        if let Some(hit) = existing {
            return Ok(hit);
        }

        let id = Uuid::new_v4().to_string();
        let ext = Path::new(&final_filename)
            .extension()
            .and_then(|e| e.to_str())
            .filter(|e| e.len() <= 16 && e.chars().all(|c| c.is_ascii_alphanumeric()))
            .map(|e| format!(".{}", e.to_ascii_lowercase()))
            .unwrap_or_default();
        let rel_path = format!("{}{ext}", &digest[..32]);
        fs::create_dir_all(&files_root).map_err(|e| e.to_string())?;
        let disk_path = files_root.join(&rel_path);
        fs::write(&disk_path, &bytes).map_err(|e| e.to_string())?;

        let now = unix_secs_f64();
        let size_bytes = bytes.len() as i64;
        conn.execute(
            "INSERT INTO library_files \
             (id, sha256, filename, mime_type, size_bytes, library_path, created_at, updated_at, is_deleted, deleted_at) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7, 0, NULL)",
            params![id, digest, final_filename, final_mime, size_bytes, rel_path, now],
        )
        .map_err(|e| e.to_string())?;

        Ok(FileLibraryEntry {
            id,
            sha256: digest,
            filename: final_filename,
            mime_type: final_mime,
            size_bytes,
            library_path: rel_path,
            created_at: now,
            updated_at: now,
            is_deleted: false,
            deleted_at: None,
        })
    })
    .await;

    match res {
        Ok(Ok(entry)) => Json(entry).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct LibrarySearchQuery {
    pub q: Option<String>,
}

pub async fn file_library_search_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: LibrarySearchQuery,
) -> Response {
    let needle = query.q.unwrap_or_default().trim().to_lowercase();
    if needle.is_empty() || needle.chars().count() > 200 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Query q must be 1 to 200 characters.",
        );
    }
    let (db_path, _) = library_dirs(&paths, &user);
    let res = tokio::task::spawn_blocking(move || -> Result<Vec<FileLibraryEntry>, String> {
        let conn = open_file_library_db(&db_path)?;
        let sql = format!("{LIBRARY_SELECT} WHERE is_deleted = 0 ORDER BY created_at DESC");
        let mut stmt = conn.prepare(&sql).map_err(|e| e.to_string())?;
        let rows: Vec<FileLibraryEntry> = stmt
            .query_map([], row_to_library_entry)
            .map_err(|e| e.to_string())?
            .flatten()
            .filter(|e| e.filename.to_lowercase().contains(&needle))
            .collect();
        Ok(rows)
    })
    .await;

    match res {
        Ok(Ok(rows)) => Json(rows).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn file_library_get_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    file_id: String,
) -> Response {
    let (db_path, _) = library_dirs(&paths, &user);
    let res = tokio::task::spawn_blocking(move || -> Result<Option<FileLibraryEntry>, String> {
        let conn = open_file_library_db(&db_path)?;
        conn.query_row(
            &format!("{LIBRARY_SELECT} WHERE id = ?1"),
            params![file_id],
            row_to_library_entry,
        )
        .optional()
        .map_err(|e| e.to_string())
    })
    .await;

    match res {
        Ok(Ok(Some(entry))) => Json(entry).into_response(),
        Ok(Ok(None)) => err_resp(StatusCode::NOT_FOUND, "File not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn file_library_download_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    file_id: String,
    head_only: bool,
) -> Response {
    let (db_path, files_root) = library_dirs(&paths, &user);
    let res = tokio::task::spawn_blocking(
        move || -> Result<(FileLibraryEntry, Vec<u8>, u64), (StatusCode, String)> {
            let conn = open_file_library_db(&db_path)
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
            let entry: Option<FileLibraryEntry> = conn
                .query_row(
                    &format!("{LIBRARY_SELECT} WHERE id = ?1"),
                    params![file_id],
                    row_to_library_entry,
                )
                .optional()
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            let Some(entry) = entry else {
                return Err((StatusCode::NOT_FOUND, "File not found".to_string()));
            };
            if entry.is_deleted {
                return Err((StatusCode::NOT_FOUND, "File not found".to_string()));
            }
            let Some(rel) = safe_relative_path(&entry.library_path) else {
                return Err((StatusCode::NOT_FOUND, "File not found on disk".to_string()));
            };
            let Some(disk_path) = confined_existing_file(&files_root, &rel) else {
                return Err((StatusCode::NOT_FOUND, "File not found on disk".to_string()));
            };
            let len = fs::metadata(&disk_path).map(|m| m.len()).unwrap_or(0);
            let bytes = if head_only {
                Vec::new()
            } else {
                fs::read(&disk_path)
                    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?
            };
            Ok((entry, bytes, len))
        },
    )
    .await;

    match res {
        Ok(Ok((entry, bytes, len))) => {
            let mime = guess_mime_type(&entry.filename);
            let safe_name = sanitize_header_filename(&entry.filename);
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, mime)
                .header(header::CONTENT_LENGTH, len.to_string())
                .header(
                    header::CONTENT_DISPOSITION,
                    format!("attachment; filename=\"{safe_name}\""),
                )
                .header(
                    header::CACHE_CONTROL,
                    "private, max-age=31536000, immutable",
                )
                .header("x-content-type-options", "nosniff")
                .body(if head_only {
                    Body::empty()
                } else {
                    Body::from(bytes)
                })
                .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
        }
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn file_library_delete_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    file_id: String,
) -> Response {
    let (db_path, _) = library_dirs(&paths, &user);
    let fid = file_id.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<bool, String> {
        let conn = open_file_library_db(&db_path)?;
        let now = unix_secs_f64();
        let changed = conn
            .execute(
                "UPDATE library_files SET is_deleted = 1, deleted_at = ?1, updated_at = ?1 \
                 WHERE id = ?2 AND is_deleted = 0",
                params![now, fid],
            )
            .map_err(|e| e.to_string())?;
        Ok(changed > 0)
    })
    .await;

    match res {
        Ok(Ok(true)) => Json(json!({ "id": file_id, "deleted": true })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "File not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn file_library_restore_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    file_id: String,
) -> Response {
    let (db_path, _) = library_dirs(&paths, &user);
    let fid = file_id.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<bool, (StatusCode, String)> {
        let conn = open_file_library_db(&db_path)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        let existing: Option<(String, i64)> = conn
            .query_row(
                "SELECT sha256, is_deleted FROM library_files WHERE id = ?1",
                params![fid],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let Some((digest, is_deleted)) = existing else {
            return Ok(false);
        };
        if is_deleted == 0 {
            return Ok(true);
        }
        let conflict: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM library_files WHERE sha256 = ?1 AND is_deleted = 0 AND id != ?2)",
                params![digest, fid],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            != 0;
        if conflict {
            return Err((
                StatusCode::CONFLICT,
                "An active library entry with identical content already exists.".to_string(),
            ));
        }
        let now = unix_secs_f64();
        conn.execute(
            "UPDATE library_files SET is_deleted = 0, deleted_at = NULL, updated_at = ?1 WHERE id = ?2",
            params![now, fid],
        )
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(true)
    })
    .await;

    match res {
        Ok(Ok(true)) => Json(json!({ "id": file_id, "restored": true })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "File not found"),
        Ok(Err((st, msg))) => err_resp(st, msg),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── 4. Creation Drafts Review & Approve (`/api/creations/drafts/*`) ──────

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CreationDraftRecord {
    id: String,
    kind: String,
    #[serde(default)]
    session_id: String,
    name: String,
    #[serde(default)]
    description: String,
    #[serde(default)]
    content: String,
    #[serde(default)]
    tags: Vec<String>,
    #[serde(default)]
    references: Vec<Value>,
    #[serde(default = "default_draft_status")]
    status: String,
    #[serde(default)]
    created_name: Option<String>,
    #[serde(default)]
    replaced: bool,
}

fn default_draft_status() -> String {
    "pending".to_string()
}

fn creation_draft_file(
    paths: &RuntimePaths,
    user: &CurrentUser,
    draft_id: &str,
) -> Option<PathBuf> {
    let safe_id = safe_single_segment(draft_id)?;
    Some(
        paths
            .runtime_state_dir_for_user(&user.id, user.is_admin())
            .join("creations")
            .join(format!("{safe_id}.json")),
    )
}

fn creation_name_in_use(paths: &RuntimePaths, user: &CurrentUser, kind: &str, name: &str) -> bool {
    match kind {
        "persona" => paths
            .personas_dir_for_user(&user.id, user.is_admin())
            .join(name)
            .join("PERSONA.md")
            .is_file(),
        "skill" => paths
            .skills_dir_for_user(&user.id, user.is_admin())
            .join(name)
            .join("SKILL.md")
            .is_file(),
        _ => false,
    }
}

fn is_valid_creation_slug(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 64
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes
            .iter()
            .all(|&b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

pub async fn creations_get_draft_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    draft_id: String,
) -> Response {
    let Some(path) = creation_draft_file(&paths, &user, &draft_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Creation draft not found");
    };
    let res = tokio::task::spawn_blocking(move || -> Option<Value> {
        let raw = fs::read_to_string(&path).ok()?;
        let draft: CreationDraftRecord = serde_json::from_str(&raw).ok()?;
        if !matches!(draft.kind.as_str(), "skill" | "persona") {
            return None;
        }
        let approval = if draft.status == "created" {
            "done"
        } else if !creation_name_in_use(&paths, &user, &draft.kind, &draft.name) {
            "create"
        } else {
            "conflict"
        };
        Some(json!({ "draft": draft, "approval": approval }))
    })
    .await;

    match res {
        Ok(Some(val)) => Json(val).into_response(),
        Ok(None) => err_resp(StatusCode::NOT_FOUND, "Creation draft not found"),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ApproveCreationPayload {
    pub name: Option<String>,
    pub description: Option<String>,
    pub content: Option<String>,
    pub tags: Option<Vec<String>>,
}

pub async fn creations_approve_draft_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    draft_id: String,
    payload: ApproveCreationPayload,
) -> Response {
    let Some(path) = creation_draft_file(&paths, &user, &draft_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Creation draft not found");
    };
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let raw = fs::read_to_string(&path).map_err(|_| {
            (
                StatusCode::NOT_FOUND,
                "Creation draft not found".to_string(),
            )
        })?;
        let mut draft: CreationDraftRecord = serde_json::from_str(&raw).map_err(|_| {
            (
                StatusCode::NOT_FOUND,
                "Creation draft not found".to_string(),
            )
        })?;
        let href = match draft.kind.as_str() {
            "skill" => "/skills",
            "persona" => "/personas",
            _ => {
                return Err((
                    StatusCode::NOT_FOUND,
                    "Creation draft not found".to_string(),
                ));
            }
        };
        if draft.status == "created" {
            return Ok(json!({
                "draft": draft,
                "saved_name": draft.created_name,
                "replaced": draft.replaced,
                "already_created": true,
                "href": href,
            }));
        }

        let name = payload
            .name
            .unwrap_or_else(|| draft.name.clone())
            .trim()
            .to_ascii_lowercase();
        if !is_valid_creation_slug(&name) {
            return Err((
                StatusCode::BAD_REQUEST,
                "Name must match ^[a-z0-9][a-z0-9-]{0,63}$".to_string(),
            ));
        }
        let desc = payload
            .description
            .unwrap_or_else(|| draft.description.clone());
        let content = payload.content.unwrap_or_else(|| draft.content.clone());
        let tags = payload.tags.unwrap_or_else(|| draft.tags.clone());

        if creation_name_in_use(&paths, &user, &draft.kind, &name) {
            return Err((
                StatusCode::CONFLICT,
                format!(
                    "A {} named \"{name}\" already exists. Rename the draft.",
                    draft.kind
                ),
            ));
        }

        let safe_desc = desc.replace('"', "\\\"");
        match draft.kind.as_str() {
            "persona" => {
                let dir = paths
                    .personas_dir_for_user(&user.id, user.is_admin())
                    .join(&name);
                fs::create_dir_all(&dir)
                    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
                let md = format!(
                    "---\nname: {name}\ndescription: \"{safe_desc}\"\n---\n\n{}",
                    content.trim()
                );
                fs::write(dir.join("PERSONA.md"), md)
                    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            }
            "skill" => {
                let dir = paths
                    .skills_dir_for_user(&user.id, user.is_admin())
                    .join(&name);
                fs::create_dir_all(&dir)
                    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
                let tags_yaml = if tags.is_empty() {
                    String::new()
                } else {
                    let quoted: Vec<String> = tags
                        .iter()
                        .map(|t| format!("\"{}\"", t.replace('"', "\\\"")))
                        .collect();
                    format!("\ntags: [{}]", quoted.join(", "))
                };
                let md = format!(
                    "---\nname: {name}\ndescription: \"{safe_desc}\"{tags_yaml}\n---\n\n{}",
                    content.trim()
                );
                fs::write(dir.join("SKILL.md"), md)
                    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            }
            _ => unreachable!(),
        }

        draft.name = name.clone();
        draft.description = desc;
        draft.content = content;
        draft.tags = tags;
        draft.status = "created".to_string();
        draft.created_name = Some(name.clone());
        draft.replaced = false;
        if let Ok(serialized) = serde_json::to_string_pretty(&draft) {
            let _ = fs::write(&path, serialized);
        }

        Ok(json!({
            "draft": draft,
            "saved_name": name,
            "replaced": false,
            "already_created": false,
            "href": href,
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

// ── 5. Admin Workspace File Manager (`/api/settings/workspace/files*`) ───

fn resolve_managed_workspace_root(
    paths: &RuntimePaths,
    user: &CurrentUser,
    workspace_id: &str,
) -> Result<(String, PathBuf), (StatusCode, String)> {
    let ws_id = workspace_id.trim();
    if ws_id.is_empty() {
        let root = paths
            .user_workspace_root(&user.id, user.is_admin())
            .join("user")
            .join("workspace");
        let _ = fs::create_dir_all(&root);
        return Ok((String::new(), root));
    }
    let catalog_file = paths
        .runtime_state_dir_for_user(&user.id, user.is_admin())
        .join("workspaces")
        .join("catalog.json");
    if let Ok(raw) = fs::read_to_string(&catalog_file)
        && let Ok(parsed) = serde_json::from_str::<Value>(&raw)
        && let Some(arr) = parsed.get("workspaces").and_then(Value::as_array)
    {
        for row in arr {
            if row.get("workspace_id").and_then(Value::as_str) == Some(ws_id)
                && let Some(p) = row.get("path").and_then(Value::as_str)
            {
                let pb = PathBuf::from(p);
                if pb.is_dir() {
                    return Ok((ws_id.to_string(), pb));
                }
            }
        }
    }
    Err((
        StatusCode::NOT_FOUND,
        format!("Workspace not found: {ws_id}"),
    ))
}

fn grants_file_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .runtime_state_dir_for_user(&user.id, user.is_admin())
        .join("workspaces")
        .join("file_grants.json")
}

fn load_file_grants(path: &Path) -> BTreeMap<String, Value> {
    fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str::<BTreeMap<String, Value>>(&raw).ok())
        .unwrap_or_default()
}

fn save_file_grants(path: &Path, map: &BTreeMap<String, Value>) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let raw = serde_json::to_string_pretty(map).map_err(|e| e.to_string())?;
    fs::write(path, raw).map_err(|e| e.to_string())
}

fn is_workspace_granted(paths: &RuntimePaths, user: &CurrentUser, ws_id: &str) -> bool {
    let grants = load_file_grants(&grants_file_path(paths, user));
    grants
        .get(ws_id)
        .and_then(|v| v.get("granted"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

#[derive(Debug, Default, Deserialize)]
pub struct WorkspaceFilesQuery {
    #[serde(default)]
    pub workspace_id: String,
    #[serde(default)]
    pub path: String,
    pub overwrite: Option<bool>,
}

pub async fn ws_files_list_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: WorkspaceFilesQuery,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (ws_id, root) = resolve_managed_workspace_root(&paths, &user, &query.workspace_id)?;
        let Some(rel) = safe_relative_path(&query.path) else {
            return Err((StatusCode::BAD_REQUEST, "Invalid path.".to_string()));
        };
        let target = root.join(&rel);
        if !target.is_dir() {
            return Err((StatusCode::BAD_REQUEST, "Directory not found.".to_string()));
        }
        let mut entries = Vec::new();
        if let Ok(rd) = fs::read_dir(&target) {
            for item in rd.flatten() {
                let name = item.file_name().to_string_lossy().into_owned();
                if name == ".trash" || name == ".runtime" {
                    continue;
                }
                let meta = item.metadata().ok();
                let is_dir = meta.as_ref().is_some_and(fs::Metadata::is_dir);
                let size = meta.as_ref().map_or(0, fs::Metadata::len);
                let modified = meta
                    .as_ref()
                    .and_then(|m| m.modified().ok())
                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                    .map_or(0.0, |d| d.as_secs_f64());
                let entry_rel = if rel.as_os_str().is_empty() {
                    name.clone()
                } else {
                    format!("{}/{name}", rel.to_string_lossy().replace('\\', "/"))
                };
                entries.push(json!({
                    "name": name,
                    "path": entry_rel,
                    "kind": if is_dir { "directory" } else { "file" },
                    "is_dir": is_dir,
                    "size_bytes": size,
                    "modified_at": modified,
                }));
            }
        }
        entries.sort_by(|a, b| {
            let ad = a["is_dir"].as_bool().unwrap_or(false);
            let bd = b["is_dir"].as_bool().unwrap_or(false);
            bd.cmp(&ad).then_with(|| {
                a["name"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(b["name"].as_str().unwrap_or(""))
            })
        });
        let granted = is_workspace_granted(&paths, &user, &ws_id);
        Ok(json!({
            "workspace_id": ws_id,
            "path": rel.to_string_lossy().replace('\\', "/"),
            "granted": granted,
            "entries": entries,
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

pub async fn ws_files_get_grant_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: WorkspaceFilesQuery,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (ws_id, _) = resolve_managed_workspace_root(&paths, &user, &query.workspace_id)?;
        let granted = is_workspace_granted(&paths, &user, &ws_id);
        Ok(json!({ "workspace_id": ws_id, "granted": granted }))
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

pub async fn ws_files_set_grant_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: WorkspaceFilesQuery,
    granted: bool,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (ws_id, _) = resolve_managed_workspace_root(&paths, &user, &query.workspace_id)?;
        let gpath = grants_file_path(&paths, &user);
        let mut map = load_file_grants(&gpath);
        if granted {
            map.insert(
                ws_id.clone(),
                json!({ "granted": true, "updated_at": unix_secs_f64() }),
            );
        } else {
            map.remove(&ws_id);
        }
        save_file_grants(&gpath, &map).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "workspace_id": ws_id, "granted": granted }))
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
pub struct WsCreateFolderPayload {
    pub path: String,
}

pub async fn ws_files_create_folder_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: WorkspaceFilesQuery,
    payload: WsCreateFolderPayload,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (ws_id, root) = resolve_managed_workspace_root(&paths, &user, &query.workspace_id)?;
        if !is_workspace_granted(&paths, &user, &ws_id) {
            return Err((
                StatusCode::FORBIDDEN,
                "Grant file management permission for this workspace first.".to_string(),
            ));
        }
        let Some(rel) = safe_relative_path(&payload.path).filter(|p| !p.as_os_str().is_empty())
        else {
            return Err((StatusCode::BAD_REQUEST, "Invalid folder path.".to_string()));
        };
        let target = root.join(&rel);
        fs::create_dir_all(&target).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
        Ok(json!({
            "workspace_id": ws_id,
            "path": rel.to_string_lossy().replace('\\', "/"),
            "created": true,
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

pub async fn ws_files_upload_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: WorkspaceFilesQuery,
    mut multipart: Multipart,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let overwrite = query.overwrite.unwrap_or(true);
    let mut upload_name: Option<String> = None;
    let mut upload_bytes: Option<Vec<u8>> = None;

    while let Ok(Some(field)) = multipart.next_field().await {
        if field.name() == Some("file") {
            upload_name = field.file_name().map(str::to_string);
            match field.bytes().await {
                Ok(b) => {
                    if b.len() > MAX_WORKSPACE_UPLOAD_BYTES {
                        return err_resp(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            "The file exceeds the 50 MB upload limit.",
                        );
                    }
                    upload_bytes = Some(b.to_vec());
                }
                Err(e) => {
                    return err_resp(
                        StatusCode::BAD_REQUEST,
                        format!("Failed to read upload: {e}"),
                    );
                }
            }
            break;
        }
    }

    let (Some(raw_name), Some(bytes)) = (upload_name, upload_bytes) else {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "A file is required.");
    };
    let Some(clean_name) = Path::new(&raw_name)
        .file_name()
        .and_then(|n| n.to_str())
        .and_then(safe_single_segment)
    else {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid filename.");
    };

    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (ws_id, root) = resolve_managed_workspace_root(&paths, &user, &query.workspace_id)?;
        if !is_workspace_granted(&paths, &user, &ws_id) {
            return Err((
                StatusCode::FORBIDDEN,
                "Grant file management permission for this workspace first.".to_string(),
            ));
        }
        let Some(rel_dir) = safe_relative_path(&query.path) else {
            return Err((StatusCode::BAD_REQUEST, "Invalid target path.".to_string()));
        };
        let dir = root.join(&rel_dir);
        fs::create_dir_all(&dir).map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
        let target = dir.join(&clean_name);
        if target.exists() && !overwrite {
            return Err((
                StatusCode::CONFLICT,
                format!("File already exists: {clean_name}"),
            ));
        }
        fs::write(&target, &bytes)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let final_rel = if rel_dir.as_os_str().is_empty() {
            clean_name.clone()
        } else {
            format!(
                "{}/{clean_name}",
                rel_dir.to_string_lossy().replace('\\', "/")
            )
        };
        Ok(json!({
            "workspace_id": ws_id,
            "path": final_rel,
            "name": clean_name,
            "size_bytes": bytes.len(),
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
pub struct WsRenamePayload {
    pub path: String,
    pub new_name: String,
}

pub async fn ws_files_rename_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: WorkspaceFilesQuery,
    payload: WsRenamePayload,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (ws_id, root) = resolve_managed_workspace_root(&paths, &user, &query.workspace_id)?;
        if !is_workspace_granted(&paths, &user, &ws_id) {
            return Err((
                StatusCode::FORBIDDEN,
                "Grant file management permission for this workspace first.".to_string(),
            ));
        }
        let Some(rel) = safe_relative_path(&payload.path).filter(|p| !p.as_os_str().is_empty())
        else {
            return Err((StatusCode::BAD_REQUEST, "Invalid path.".to_string()));
        };
        let Some(new_name) = safe_single_segment(&payload.new_name) else {
            return Err((StatusCode::BAD_REQUEST, "Invalid new name.".to_string()));
        };
        let src = root.join(&rel);
        if !src.exists() {
            return Err((StatusCode::BAD_REQUEST, "Entry not found.".to_string()));
        }
        let parent = rel.parent().unwrap_or_else(|| Path::new(""));
        let dst_rel = parent.join(&new_name);
        let dst = root.join(&dst_rel);
        if dst.exists() {
            return Err((
                StatusCode::CONFLICT,
                "Target name already exists.".to_string(),
            ));
        }
        fs::rename(&src, &dst).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(json!({
            "workspace_id": ws_id,
            "path": dst_rel.to_string_lossy().replace('\\', "/"),
            "name": new_name,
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
pub struct WsDeletePayload {
    pub path: String,
}

pub async fn ws_files_delete_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: WorkspaceFilesQuery,
    payload: WsDeletePayload,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (ws_id, root) = resolve_managed_workspace_root(&paths, &user, &query.workspace_id)?;
        if !is_workspace_granted(&paths, &user, &ws_id) {
            return Err((
                StatusCode::FORBIDDEN,
                "Grant file management permission for this workspace first.".to_string(),
            ));
        }
        let Some(rel) = safe_relative_path(&payload.path).filter(|p| !p.as_os_str().is_empty())
        else {
            return Err((StatusCode::BAD_REQUEST, "Invalid path.".to_string()));
        };
        let src = root.join(&rel);
        if !src.exists() {
            return Err((StatusCode::BAD_REQUEST, "Entry not found.".to_string()));
        }
        let batch = format!("b{}", unix_secs_f64() as u64);
        let slot = Uuid::new_v4().simple().to_string()[..12].to_string();
        let trash_slot = root.join(".trash").join(&batch).join(&slot);
        fs::create_dir_all(&trash_slot)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let fname = rel
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("item")
            .to_string();
        let meta = json!({
            "batch": batch,
            "slot": slot,
            "name": fname,
            "original_path": rel.to_string_lossy().replace('\\', "/"),
            "is_dir": src.is_dir(),
            "deleted_at": unix_secs_f64(),
        });
        fs::rename(&src, trash_slot.join(&fname))
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let _ = fs::write(
            trash_slot.join(".meta.json"),
            serde_json::to_string_pretty(&meta).unwrap_or_default(),
        );
        Ok(json!({ "trashed": meta }))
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

pub async fn ws_files_trash_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: WorkspaceFilesQuery,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (ws_id, root) = resolve_managed_workspace_root(&paths, &user, &query.workspace_id)?;
        let trash_root = root.join(".trash");
        let mut items = Vec::new();
        if let Ok(batches) = fs::read_dir(&trash_root) {
            for b in batches.flatten() {
                if let Ok(slots) = fs::read_dir(b.path()) {
                    for s in slots.flatten() {
                        let meta_path = s.path().join(".meta.json");
                        if let Ok(raw) = fs::read_to_string(&meta_path)
                            && let Ok(val) = serde_json::from_str::<Value>(&raw)
                        {
                            items.push(val);
                        }
                    }
                }
            }
        }
        Ok(json!({ "workspace_id": ws_id, "items": items }))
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
pub struct WsRestorePayload {
    pub batch: String,
    pub slot: String,
    #[serde(default)]
    pub destination: String,
}

pub async fn ws_files_restore_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: WorkspaceFilesQuery,
    payload: WsRestorePayload,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (ws_id, root) = resolve_managed_workspace_root(&paths, &user, &query.workspace_id)?;
        if !is_workspace_granted(&paths, &user, &ws_id) {
            return Err((
                StatusCode::FORBIDDEN,
                "Grant file management permission for this workspace first.".to_string(),
            ));
        }
        let Some(batch) = safe_single_segment(&payload.batch) else {
            return Err((StatusCode::BAD_REQUEST, "Invalid trash batch.".to_string()));
        };
        let Some(slot) = safe_single_segment(&payload.slot) else {
            return Err((StatusCode::BAD_REQUEST, "Invalid trash slot.".to_string()));
        };
        let slot_dir = root.join(".trash").join(&batch).join(&slot);
        let raw = fs::read_to_string(slot_dir.join(".meta.json")).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                "Trashed entry not found.".to_string(),
            )
        })?;
        let meta: Value = serde_json::from_str(&raw).map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                "Corrupted trash metadata.".to_string(),
            )
        })?;
        let name = meta["name"].as_str().unwrap_or("");
        let orig_path = meta["original_path"].as_str().unwrap_or(name);
        let dest_rel = if payload.destination.trim().is_empty() {
            safe_relative_path(orig_path)
        } else {
            safe_relative_path(&payload.destination).map(|d| d.join(name))
        }
        .ok_or_else(|| {
            (
                StatusCode::BAD_REQUEST,
                "Invalid restore destination.".to_string(),
            )
        })?;
        let src = slot_dir.join(name);
        let dst = root.join(&dest_rel);
        if dst.exists() {
            return Err((
                StatusCode::CONFLICT,
                "An entry already exists at the restore destination.".to_string(),
            ));
        }
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        }
        fs::rename(&src, &dst).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let _ = fs::remove_dir_all(&slot_dir);
        Ok(json!({
            "workspace_id": ws_id,
            "restored_path": dest_rel.to_string_lossy().replace('\\', "/"),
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

pub async fn ws_files_preview_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: WorkspaceFilesQuery,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    if query.path.trim().is_empty() {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "A file path is required.");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let (ws_id, root) = resolve_managed_workspace_root(&paths, &user, &query.workspace_id)?;
        let Some(rel) = safe_relative_path(&query.path).filter(|p| !p.as_os_str().is_empty())
        else {
            return Err((StatusCode::BAD_REQUEST, "Invalid path.".to_string()));
        };
        let Some(file_path) = confined_existing_file(&root, &rel) else {
            return Err((StatusCode::BAD_REQUEST, "File not found.".to_string()));
        };
        let bytes =
            fs::read(&file_path).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let truncated = bytes.len() > MAX_PREVIEW_BYTES;
        let slice = &bytes[..bytes.len().min(MAX_PREVIEW_BYTES)];
        let content = String::from_utf8_lossy(slice).into_owned();
        Ok(json!({
            "workspace_id": ws_id,
            "path": rel.to_string_lossy().replace('\\', "/"),
            "content": content,
            "truncated": truncated,
            "size_bytes": bytes.len(),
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
