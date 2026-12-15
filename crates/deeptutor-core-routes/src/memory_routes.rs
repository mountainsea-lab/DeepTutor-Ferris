//! Phase 2.3 native Memory v3 handlers matching `deeptutor/api/routers/memory.py`
//! and `deeptutor/services/memory/{paths,document,store}.py`.
//!
//! Covers all deterministic file/document/trace routes:
//! - `GET  /api/memory/overview`
//! - `GET  /api/memory/resolve_entry/{entry_id}`
//! - `GET  /api/memory/backup`
//! - `GET  /api/memory/doc/{layer}/{key}`
//! - `PUT  /api/memory/doc/{layer}/{key}`
//! - `DELETE /api/memory/doc/{layer}/{key}/entry/{entry_id}`
//! - `POST /api/memory/doc/{layer}/{key}/reset`
//! - `GET  /api/memory/trace/{surface}`
//! - `DELETE /api/memory/trace/{surface}`
//! - `DELETE /api/memory/trace/{surface}/day/{day}`
//!
//! LLM consolidator runs (`/runs/*`) and workspace snapshot diff endpoints
//! transparently fall back to Python.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

pub const SURFACES: &[&str] = &[
    "chat", "notebook", "quiz", "kb", "book", "partner", "cowriter",
];
pub const L3_SLOTS: &[&str] = &["recent", "profile", "scope", "preferences"];

const CROCKFORD: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

fn entry_id_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^m_[0-9A-HJKMNP-TV-Z]{26}$").expect("valid regex"))
}

fn anchored_bullet_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"<!--\s*(m_[0-9A-HJKMNP-TV-Z]{26})\s*-->|\[\^(m_[0-9A-HJKMNP-TV-Z]{26})\]\s*$")
            .expect("valid regex")
    })
}

/// Generate a Crockford Base32 ULID-compatible `m_<26>` anchor id matching `memory/ids.py`.
pub fn new_memory_entry_id() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0);
    let rand_bytes = *Uuid::new_v4().as_bytes();
    let mut ulid = [0u8; 16];
    // 48-bit big-endian timestamp
    ulid[0] = ((millis >> 40) & 0xFF) as u8;
    ulid[1] = ((millis >> 32) & 0xFF) as u8;
    ulid[2] = ((millis >> 24) & 0xFF) as u8;
    ulid[3] = ((millis >> 16) & 0xFF) as u8;
    ulid[4] = ((millis >> 8) & 0xFF) as u8;
    ulid[5] = (millis & 0xFF) as u8;
    ulid[6..16].copy_from_slice(&rand_bytes[6..16]);

    // Encode 128 bits into 26 Crockford Base32 characters
    let v = u128::from_be_bytes(ulid);
    let mut chars = [b'0'; 26];
    for (i, ch) in chars.iter_mut().enumerate() {
        let shift = (25 - i) * 5;
        let idx = ((v >> shift) & 0x1F) as usize;
        *ch = CROCKFORD[idx];
    }
    format!(
        "m_{}",
        std::str::from_utf8(&chars).unwrap_or("00000000000000000000000000")
    )
}

/// Anchor any un-anchored `- ` bullet lines inside `## ` sections with `<!--m_...-->`.
pub fn anchor_new_entries(md: &str) -> String {
    let re = anchored_bullet_regex();
    let mut in_section = false;
    let mut out = Vec::new();
    for line in md.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("## ") {
            in_section = true;
            out.push(line.to_string());
            continue;
        }
        if trimmed == "---" {
            in_section = false;
            out.push(line.to_string());
            continue;
        }
        if in_section && trimmed.starts_with("- ") && !re.is_match(line) {
            let id = new_memory_entry_id();
            out.push(format!("{} <!--{}-->", line.trim_end(), id));
        } else {
            out.push(line.to_string());
        }
    }
    let mut joined = out.join("\n");
    if md.ends_with('\n') || !joined.is_empty() {
        joined.push('\n');
    }
    joined
}

fn count_entries(md: &str) -> usize {
    let re = anchored_bullet_regex();
    md.lines().filter(|l| re.is_match(l)).count()
}

fn contains_entry_id(md: &str, entry_id: &str) -> bool {
    let re = anchored_bullet_regex();
    md.lines().any(|line| {
        re.captures(line).is_some_and(|cap| {
            cap.get(1).or_else(|| cap.get(2)).map(|m| m.as_str()) == Some(entry_id)
        })
    })
}

fn remove_entry_line(md: &str, entry_id: &str) -> Option<String> {
    let re = anchored_bullet_regex();
    let mut removed = false;
    let mut kept = Vec::new();
    for line in md.lines() {
        let matches = re.captures(line).is_some_and(|cap| {
            cap.get(1).or_else(|| cap.get(2)).map(|m| m.as_str()) == Some(entry_id)
        });
        if matches && !removed {
            removed = true;
            continue;
        }
        kept.push(line);
    }
    if !removed {
        return None;
    }
    let mut out = kept.join("\n");
    if !out.is_empty() {
        out.push('\n');
    }
    Some(out)
}

fn atomic_write_text(path: &Path, content: &str) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(format!("tmp.{}", Uuid::new_v4().simple()));
    fs::write(&tmp, content.as_bytes())?;
    match fs::rename(&tmp, path) {
        Ok(()) => Ok(()),
        Err(_) => {
            fs::write(path, content.as_bytes())?;
            let _ = fs::remove_file(&tmp);
            Ok(())
        }
    }
}

fn validate_layer_and_key(
    layer: &str,
    key: &str,
) -> Result<(&'static str, &'static str), Response> {
    match layer {
        "L2" => {
            if let Some(&s) = SURFACES.iter().find(|&&s| s == key) {
                Ok(("L2", s))
            } else {
                Err((
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": format!("unknown surface {key:?}") })),
                )
                    .into_response())
            }
        }
        "L3" => {
            if let Some(&s) = L3_SLOTS.iter().find(|&&s| s == key) {
                Ok(("L3", s))
            } else {
                Err((
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": format!("unknown L3 slot {key:?}") })),
                )
                    .into_response())
            }
        }
        _ => Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "layer must be L2 or L3" })),
        )
            .into_response()),
    }
}

fn validate_surface(surface: &str) -> Result<&'static str, Response> {
    SURFACES
        .iter()
        .find(|&&s| s == surface)
        .copied()
        .ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": format!("unknown surface {surface:?}") })),
            )
                .into_response()
        })
}

fn doc_path(root: &Path, layer: &str, key: &str) -> PathBuf {
    root.join(layer).join(format!("{key}.md"))
}

fn meta_sidecar_path(root: &Path, layer: &str, key: &str) -> PathBuf {
    root.join(layer).join(format!(".{key}.meta.json"))
}

fn iso_utc_from_mtime(path: &Path) -> Option<String> {
    let meta = fs::metadata(path).ok()?;
    let modified = meta.modified().ok()?;
    let secs = modified.duration_since(UNIX_EPOCH).ok()?.as_secs();
    Some(format_unix_iso8601(secs))
}

fn format_unix_iso8601(secs: u64) -> String {
    // Civil date conversion (Howard Hinnant algorithm) — avoids extra chrono dependency.
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hh = rem / 3600;
    let mm = (rem % 3600) / 60;
    let ss = rem % 60;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}Z")
}

fn count_trace_backlog(root: &Path, surface: &str) -> usize {
    let dir = root.join("trace").join(surface);
    let Ok(entries) = fs::read_dir(dir) else {
        return 0;
    };
    let mut total = 0usize;
    for entry in entries.flatten() {
        let p = entry.path();
        if p.extension().and_then(|e| e.to_str()) == Some("jsonl")
            && let Ok(text) = fs::read_to_string(&p)
        {
            total += text.lines().filter(|l| !l.trim().is_empty()).count();
        }
    }
    total
}

#[derive(Debug, Serialize)]
pub struct DocOverviewRow {
    pub layer: &'static str,
    pub key: &'static str,
    pub exists: bool,
    pub updated_at: Option<String>,
    pub entry_count: usize,
    pub backlog: usize,
}

pub async fn get_memory_overview_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let mut docs = Vec::with_capacity(SURFACES.len() + L3_SLOTS.len());
        for &surf in SURFACES {
            let p = doc_path(&root, "L2", surf);
            let exists = p.is_file();
            let entry_count = if exists {
                fs::read_to_string(&p)
                    .map(|s| count_entries(&s))
                    .unwrap_or(0)
            } else {
                0
            };
            let updated_at = if exists { iso_utc_from_mtime(&p) } else { None };
            let backlog = count_trace_backlog(&root, surf);
            docs.push(DocOverviewRow {
                layer: "L2",
                key: surf,
                exists,
                updated_at,
                entry_count,
                backlog,
            });
        }
        for &slot in L3_SLOTS {
            let p = doc_path(&root, "L3", slot);
            let exists = p.is_file();
            let entry_count = if exists {
                fs::read_to_string(&p)
                    .map(|s| count_entries(&s))
                    .unwrap_or(0)
            } else {
                0
            };
            let updated_at = if exists { iso_utc_from_mtime(&p) } else { None };
            docs.push(DocOverviewRow {
                layer: "L3",
                key: slot,
                exists,
                updated_at,
                entry_count,
                backlog: 0,
            });
        }

        let mut backups = Vec::new();
        let backup_dir = root.join("backup");
        if let Ok(entries) = fs::read_dir(backup_dir) {
            for e in entries.flatten() {
                if e.path().is_dir()
                    && let Some(name) = e.file_name().to_str()
                {
                    backups.push(name.to_string());
                }
            }
            backups.sort();
        }
        json!({ "docs": docs, "backups": backups })
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn resolve_memory_entry_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    entry_id: String,
) -> Response {
    if !entry_id_regex().is_match(&entry_id) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "not a valid entry id" })),
        )
            .into_response();
    }
    let root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        for &surf in SURFACES {
            let p = doc_path(&root, "L2", surf);
            if let Ok(text) = fs::read_to_string(&p)
                && contains_entry_id(&text, &entry_id)
            {
                return Some(json!({
                    "layer": "L2",
                    "key": surf,
                    "entry_id": entry_id,
                }));
            }
        }
        None
    })
    .await;

    match res {
        Ok(Some(found)) => Json(found).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "detail": "entry not found in any L2 doc" })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn list_memory_backups_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let backup_dir = root.join("backup");
        let Ok(entries) = fs::read_dir(backup_dir) else {
            return json!({ "backups": [] });
        };
        let mut dirs: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        dirs.sort();
        let mut out = Vec::new();
        for d in dirs {
            let name = d
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("")
                .to_string();
            let mut files: Vec<String> = fs::read_dir(&d)
                .ok()
                .into_iter()
                .flatten()
                .flatten()
                .filter_map(|f| f.file_name().to_str().map(str::to_owned))
                .collect();
            files.sort();
            out.push(json!({ "name": name, "files": files }));
        }
        json!({ "backups": out })
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn get_memory_doc_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    layer: String,
    key: String,
) -> Response {
    let (lyr, k) = match validate_layer_and_key(&layer, &key) {
        Ok(pair) => pair,
        Err(resp) => return resp,
    };
    let root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let p = doc_path(&root, lyr, k);
        let content = fs::read_to_string(&p).unwrap_or_default();
        json!({ "layer": lyr, "key": k, "content": content })
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct MemoryDocWritePayload {
    pub content: String,
}

pub async fn put_memory_doc_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    layer: String,
    key: String,
    payload: MemoryDocWritePayload,
) -> Response {
    let (lyr, k) = match validate_layer_and_key(&layer, &key) {
        Ok(pair) => pair,
        Err(resp) => return resp,
    };
    let root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let content = payload.content;
    let res = tokio::task::spawn_blocking(move || {
        let p = doc_path(&root, lyr, k);
        let anchored = anchor_new_entries(&content);
        atomic_write_text(&p, &anchored)
    })
    .await;

    match res {
        Ok(Ok(())) => Json(json!({ "layer": lyr, "key": k, "saved": true })).into_response(),
        Ok(Err(e)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("save failed: {e}") })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn delete_memory_entry_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    layer: String,
    key: String,
    entry_id: String,
) -> Response {
    let (lyr, k) = match validate_layer_and_key(&layer, &key) {
        Ok(pair) => pair,
        Err(resp) => return resp,
    };
    let root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let eid = entry_id.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<bool, std::io::Error> {
        let p = doc_path(&root, lyr, k);
        let Ok(raw) = fs::read_to_string(&p) else {
            return Ok(false);
        };
        let Some(updated) = remove_entry_line(&raw, &eid) else {
            return Ok(false);
        };
        atomic_write_text(&p, &updated)?;
        Ok(true)
    })
    .await;

    match res {
        Ok(Ok(true)) => {
            Json(json!({ "layer": lyr, "key": k, "deleted": entry_id })).into_response()
        }
        Ok(Ok(false)) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "detail": "entry not found" })),
        )
            .into_response(),
        Ok(Err(e)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("delete failed: {e}") })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn reset_memory_doc_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    layer: String,
    key: String,
) -> Response {
    let (lyr, k) = match validate_layer_and_key(&layer, &key) {
        Ok(pair) => pair,
        Err(resp) => return resp,
    };
    let root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || -> Result<(bool, bool), std::io::Error> {
        let p = doc_path(&root, lyr, k);
        let meta = meta_sidecar_path(&root, lyr, k);
        let removed_doc = if p.exists() {
            fs::remove_file(&p)?;
            true
        } else {
            false
        };
        let removed_meta = if meta.exists() {
            fs::remove_file(&meta)?;
            true
        } else {
            false
        };
        Ok((removed_doc, removed_meta))
    })
    .await;

    match res {
        Ok(Ok((removed_doc, removed_meta))) => Json(json!({
            "layer": lyr,
            "key": k,
            "reset": true,
            "removed_doc": removed_doc,
            "removed_meta": removed_meta,
        }))
        .into_response(),
        Ok(Err(e)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("reset failed: {e}") })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct MemoryTraceQuery {
    #[serde(default = "default_trace_limit")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

fn default_trace_limit() -> usize {
    200
}

pub async fn get_memory_trace_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    surface: String,
    query: MemoryTraceQuery,
) -> Response {
    let surf = match validate_surface(&surface) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let limit = query.limit.clamp(1, 1000);
    let offset = query.offset;
    let root = paths.memory_dir_for_user(&user.id, user.is_admin());

    let res = tokio::task::spawn_blocking(move || {
        let dir = root.join("trace").join(surf);
        let mut files: Vec<PathBuf> = fs::read_dir(&dir)
            .ok()
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("jsonl"))
            .collect();
        files.sort();

        let mut events = Vec::new();
        let mut seen = 0usize;
        'outer: for file in files {
            let Ok(raw) = fs::read_to_string(&file) else {
                continue;
            };
            for line in raw.lines() {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
                    continue;
                };
                if seen < offset {
                    seen += 1;
                    continue;
                }
                events.push(val);
                seen += 1;
                if events.len() >= limit {
                    break 'outer;
                }
            }
        }
        json!({
            "surface": surf,
            "events": events,
            "offset": offset,
            "limit": limit,
        })
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn clear_memory_trace_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    surface: String,
) -> Response {
    let surf = match validate_surface(&surface) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let dir = root.join("trace").join(surf);
        let mut removed = 0usize;
        if let Ok(entries) = fs::read_dir(&dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.extension().and_then(|ext| ext.to_str()) == Some("jsonl")
                    && fs::remove_file(&p).is_ok()
                {
                    removed += 1;
                }
            }
        }
        json!({ "surface": surf, "removed_files": removed })
    })
    .await;

    match res {
        Ok(val) => Json(val).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

fn is_valid_iso_date(day: &str) -> bool {
    let bytes = day.as_bytes();
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return false;
    }
    let Ok(year) = day[0..4].parse::<u32>() else {
        return false;
    };
    let Ok(month) = day[5..7].parse::<u32>() else {
        return false;
    };
    let Ok(d) = day[8..10].parse::<u32>() else {
        return false;
    };
    (1970..=2999).contains(&year) && (1..=12).contains(&month) && (1..=31).contains(&d)
}

pub async fn clear_memory_trace_day_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    surface: String,
    day: String,
) -> Response {
    let surf = match validate_surface(&surface) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    if !is_valid_iso_date(&day) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "day must be YYYY-MM-DD" })),
        )
            .into_response();
    }
    let root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let day_clone = day.clone();
    let res = tokio::task::spawn_blocking(move || {
        let p = root
            .join("trace")
            .join(surf)
            .join(format!("{day_clone}.jsonl"));
        if !p.exists() {
            return Err(StatusCode::NOT_FOUND);
        }
        fs::remove_file(&p).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
    })
    .await;

    match res {
        Ok(Ok(())) => Json(json!({ "surface": surf, "day": day, "deleted": true })).into_response(),
        Ok(Err(StatusCode::NOT_FOUND)) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "detail": "no trace for that day" })),
        )
            .into_response(),
        _ => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": "failed to delete trace day" })),
        )
            .into_response(),
    }
}
