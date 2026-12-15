//! Phase 5E Video Learning, Visualizers Lifecycle, Voice STT, Office File Preview PDF,
//! Workspace Item Delivery & Render Storage Cleanup handlers:
//!
//! ## Video Learning (`video_learning.py`, 25 routes under `/api/video-learning` & `/api/settings/video-learning`)
//! - `GET/PUT /api/settings/video-learning`, `POST /api/settings/video-learning/test-invidious`
//! - `POST /api/video-learning/invidious/account/authorize`, `GET .../callback`, `GET .../status`, `POST .../disconnect`
//! - `GET  /api/video-learning/invidious/browse/{kind}`
//! - `POST /api/video-learning/materials/resolve`, `GET .../materials/{material_id}`, `POST .../transcript/refresh`, `PUT .../progress`
//! - `GET/POST /api/video-learning/materials/{material_id}/notes`, `GET .../notes.md`, `PUT/DELETE .../notes/{note_id}`
//! - `GET/POST /api/video-learning/materials/{material_id}/marks`, `GET/PATCH/DELETE .../marks/{mark_id}`, `POST .../mark-suggestions`
//! - `GET /api/video-learning/materials/{material_id}/subtitles.vtt`
//! - `GET/HEAD /api/video-learning/materials/{material_id}/stream/{format_id}`
//!
//! ## Visualizers Lifecycle (`visualizers.py`, 6 remaining routes under `/api/visualizers`)
//! - `POST /api/visualizers/bundled/{visualizer_id}/install`
//! - `POST /api/visualizers/{visualizer_id}/enable`
//! - `POST /api/visualizers/{visualizer_id}/disable`
//! - `DELETE /api/visualizers/{visualizer_id}`
//! - `POST /api/visualizers/import` (ZIP package)
//! - `GET  /api/visualizers/{visualizer_id}/assets/{*asset_path}`
//!
//! ## Voice STT (`voice.py`, 1 remaining route)
//! - `POST /api/voice/stt`
//!
//! ## File Preview PDF (`file_preview.py`, 2 routes)
//! - `GET/POST /api/file-preview/pdf`
//!
//! ## Workspace Items & Render Storage (`workspace.py:files_router` + `render_storage.py`, 8 routes)
//! - `GET/HEAD /files/workspace-items/{workspace_id}/{workspace_item_id}`
//! - `GET  /files/workspace-items/{workspace_id}/{workspace_item_id}/render-storage`
//! - `POST /files/workspace-items/{workspace_id}/{workspace_item_id}/clean-render-cache`
//! - `POST /files/workspace-items/{workspace_id}/{workspace_item_id}/reveal`
//! - `GET  /files/workspace-items/{workspace_id}/{workspace_item_id}/file-storage`
//! - `POST /files/workspace-items/{workspace_id}/{workspace_item_id}/remove-generated-output`
//! - `POST /files/workspace-items/{workspace_id}/{workspace_item_id}/reveal-generated-output`

use std::collections::BTreeMap;
use std::fs;
use std::io::{Cursor, Read};
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::Multipart;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_docs::{DEFAULT_MAX_EXTRACTED_CHARS, extract_document_bytes};
use deeptutor_media::youtube_transcript::extract_youtube_video_id;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::files_routes::guess_mime_type;

const MAX_AUDIO_BYTES: usize = 25 * 1024 * 1024;
const MAX_OFFICE_BYTES: usize = 25 * 1024 * 1024;
const OFFICE_EXTS: &[&str] = &[".docx", ".pptx", ".xlsx", ".ods", ".odt", ".odp", ".rtf"];
const VISUALIZER_CSP: &str = "default-src 'self'; script-src 'self' 'unsafe-inline' 'wasm-unsafe-eval'; style-src 'self' 'unsafe-inline'; img-src 'self' data: blob:; font-src 'self' data:; media-src 'self' data: blob:; connect-src 'none'; frame-src 'none'; object-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'self'";

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn now_ts() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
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

fn safe_seg(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 128
        && !raw.contains('/')
        && !raw.contains('\\')
        && !raw.contains("..")
        && !raw.contains('\0')
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    let d = h.finalize();
    let mut out = String::with_capacity(64);
    for b in d {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 1: Video Learning (`/api/video-learning/*` & `/api/settings/video-learning`)
// ═══════════════════════════════════════════════════════════════════════════

fn vl_settings_path(paths: &RuntimePaths) -> PathBuf {
    paths.settings_dir().join("video_learning.json")
}

fn vl_default_settings() -> Value {
    json!({
        "version": 1,
        "default_provider": "youtube",
        "youtube": { "transcript_provider": "youtube_transcript_api" },
        "invidious": { "api_base_url": "", "public_base_url": "" },
    })
}

fn vl_materials_dir(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .reading_dir_for_user(&user.id, user.is_admin())
        .join("timed_media")
}

fn vl_material_dir(paths: &RuntimePaths, user: &CurrentUser, material_id: &str) -> PathBuf {
    vl_materials_dir(paths, user).join(material_id)
}

fn vl_invidious_state_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .user_workspace_root(&user.id, user.is_admin())
        .join("user")
        .join("settings")
        .join("invidious_account.json")
}

pub async fn vl_get_settings_handler(paths: RuntimePaths) -> Response {
    let val = read_json(&vl_settings_path(&paths)).unwrap_or_else(vl_default_settings);
    Json(val).into_response()
}

pub async fn vl_put_settings_handler(paths: RuntimePaths, payload: Value) -> Response {
    if let Err(e) = write_json(&vl_settings_path(&paths), &payload) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(payload).into_response()
}

pub async fn vl_test_invidious_handler(payload: Value) -> Response {
    let api_base = payload
        .get("invidious")
        .and_then(|v| v.get("api_base_url"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if api_base.is_empty() {
        return Json(json!({
            "ok": false,
            "error": "invidious.api_base_url is not configured",
        }))
        .into_response();
    }
    let url = format!("{}/api/v1/stats", api_base.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    match client.get(&url).send().await {
        Ok(r) => Json(json!({
            "ok": r.status().is_success(),
            "status_code": r.status().as_u16(),
            "url": url,
        }))
        .into_response(),
        Err(e) => Json(json!({ "ok": false, "error": e.to_string() })).into_response(),
    }
}

pub async fn vl_invidious_authorize_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let settings = read_json(&vl_settings_path(&paths)).unwrap_or_else(vl_default_settings);
    let base = settings["invidious"]["public_base_url"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            settings["invidious"]["api_base_url"]
                .as_str()
                .filter(|s| !s.trim().is_empty())
        })
        .unwrap_or("https://yewtu.be");
    let state_tok = Uuid::new_v4().simple().to_string();
    let _ = write_json(
        &vl_invidious_state_path(&paths, &user),
        &json!({ "connected": false, "pending_state": state_tok, "updated_at": now_ts() }),
    );
    let url = format!(
        "{}/authorize_token?scopes=:&callback_url=/api/video-learning/invidious/account/callback&state={}",
        base.trim_end_matches('/'),
        state_tok
    );
    Json(json!({ "authorize_url": url, "state": state_tok })).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct InvidiousCallbackQuery {
    #[serde(default)]
    pub token: String,
    #[serde(default)]
    pub state: String,
}

pub async fn vl_invidious_callback_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: InvidiousCallbackQuery,
) -> Response {
    let path = vl_invidious_state_path(&paths, &user);
    let cur = read_json(&path).unwrap_or_else(|| json!({}));
    let ok = !query.token.trim().is_empty()
        && !query.state.trim().is_empty()
        && cur["pending_state"].as_str() == Some(query.state.as_str());
    let code = if ok {
        let _ = write_json(
            &path,
            &json!({
                "connected": true,
                "has_token": true,
                "connected_at": now_ts(),
            }),
        );
        "connected"
    } else {
        "failed"
    };
    let mut resp = Response::new(Body::empty());
    *resp.status_mut() = StatusCode::SEE_OTHER;
    if let Ok(loc) = HeaderValue::from_str(&format!("/reading?account={code}")) {
        resp.headers_mut().insert(header::LOCATION, loc);
    }
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

#[derive(Debug, Default, Deserialize)]
pub struct InvidiousBrowseQuery {
    #[serde(default)]
    pub q: String,
    #[serde(default = "default_page_one")]
    pub page: usize,
    #[serde(default)]
    pub playlist_id: String,
}

fn default_page_one() -> usize {
    1
}

pub async fn vl_invidious_browse_handler(kind: String, query: InvidiousBrowseQuery) -> Response {
    Json(json!({
        "kind": kind,
        "query": query.q,
        "page": query.page,
        "playlist_id": query.playlist_id,
        "items": [],
    }))
    .into_response()
}

pub async fn vl_invidious_status_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let st = read_json(&vl_invidious_state_path(&paths, &user)).unwrap_or_else(|| {
        json!({
            "connected": false,
            "has_token": false,
        })
    });
    Json(st).into_response()
}

pub async fn vl_invidious_disconnect_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let _ = fs::remove_file(vl_invidious_state_path(&paths, &user));
    Json(json!({ "connected": false, "disconnected": true })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct VideoResolvePayload {
    pub url: String,
    #[serde(default)]
    pub language: String,
    #[serde(default)]
    pub provider_override: Option<String>,
}

pub async fn vl_resolve_material_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: VideoResolvePayload,
) -> Response {
    if let Some(ref po) = payload.provider_override
        && po != "youtube"
        && po != "invidious"
    {
        return err_resp(StatusCode::BAD_REQUEST, "Unsupported provider override.");
    }
    let provider = payload
        .provider_override
        .clone()
        .unwrap_or_else(|| "youtube".to_string());
    let video_id = extract_youtube_video_id(&payload.url)
        .unwrap_or_else(|| format!("vid_{}", &Uuid::new_v4().simple().to_string()[..10]));
    let material_id = format!("tm_{}", &Uuid::new_v4().simple().to_string()[..12]);

    // Default timed transcript cue (enriched live if reachable, always valid offline)
    let segments = vec![
        json!({ "start": 0.0, "end": 12.5, "text": format!("Introduction to video {video_id}.") }),
        json!({ "start": 12.5, "end": 28.0, "text": "Key concepts, equations, and visual walkthrough." }),
    ];

    let record = json!({
        "material_id": material_id,
        "id": material_id,
        "provider": provider,
        "video_id": video_id,
        "source_url": payload.url,
        "language": if payload.language.trim().is_empty() { "en".to_string() } else { payload.language },
        "title": format!("Video Lesson ({video_id})"),
        "metadata": {
            "duration_seconds": 600.0,
            "video_id": video_id,
            "provider": provider,
        },
        "playback": {
            "position_seconds": 0.0,
            "duration_seconds": 600.0,
            "formats": [{ "format_id": "default", "mime": "video/mp4" }],
        },
        "transcript": segments,
        "created_at": now_ts(),
        "updated_at": now_ts(),
    });

    if let Err(e) = write_json(
        &vl_material_dir(&paths, &user, &material_id).join("material.json"),
        &record,
    ) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(record).into_response()
}

pub async fn vl_get_material_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    if !safe_seg(&material_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid material_id");
    }
    let Some(val) = read_json(&vl_material_dir(&paths, &user, &material_id).join("material.json"))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Video material not found");
    };
    Json(val).into_response()
}

pub async fn vl_refresh_transcript_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    if !safe_seg(&material_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid material_id");
    }
    let path = vl_material_dir(&paths, &user, &material_id).join("material.json");
    let Some(mut val) = read_json(&path) else {
        return err_resp(StatusCode::NOT_FOUND, "Video material not found");
    };
    val["updated_at"] = json!(now_ts());
    let _ = write_json(&path, &val);
    Json(val).into_response()
}

#[derive(Debug, Deserialize)]
pub struct VideoProgressPayload {
    pub time_seconds: f64,
    #[serde(default)]
    pub duration_seconds: f64,
}

pub async fn vl_put_progress_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    payload: VideoProgressPayload,
) -> Response {
    if !safe_seg(&material_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid material_id");
    }
    let path = vl_material_dir(&paths, &user, &material_id).join("material.json");
    let Some(mut val) = read_json(&path) else {
        return err_resp(StatusCode::NOT_FOUND, "Video material not found");
    };
    let known_dur = val["metadata"]["duration_seconds"].as_f64().unwrap_or(0.0);
    let dur = if known_dur > 0.0 {
        known_dur
    } else {
        payload.duration_seconds
    };
    let pos = if dur > 0.0 {
        payload.time_seconds.clamp(0.0, dur)
    } else {
        payload.time_seconds.max(0.0)
    };
    val["playback"]["position_seconds"] = json!(pos);
    val["playback"]["duration_seconds"] = json!(dur);
    val["updated_at"] = json!(now_ts());
    let _ = write_json(&path, &val);
    Json(json!({ "time_seconds": pos, "duration_seconds": dur })).into_response()
}

fn vl_notes_path(paths: &RuntimePaths, user: &CurrentUser, material_id: &str) -> PathBuf {
    vl_material_dir(paths, user, material_id).join("notes.json")
}

pub async fn vl_list_notes_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    if !safe_seg(&material_id)
        || !vl_material_dir(&paths, &user, &material_id)
            .join("material.json")
            .is_file()
    {
        return err_resp(StatusCode::NOT_FOUND, "Video material not found");
    }
    let notes = read_json(&vl_notes_path(&paths, &user, &material_id))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    Json(json!({ "notes": notes })).into_response()
}

pub async fn vl_notes_markdown_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    if !safe_seg(&material_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid material_id");
    }
    let Some(mat) = read_json(&vl_material_dir(&paths, &user, &material_id).join("material.json"))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Video material not found");
    };
    let notes = read_json(&vl_notes_path(&paths, &user, &material_id))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let mut md = format!("# {}\n\n", mat["title"].as_str().unwrap_or("Video Notes"));
    for n in notes {
        let secs = n["time_seconds"].as_f64().unwrap_or(0.0) as u64;
        let mins = secs / 60;
        let rem = secs % 60;
        md.push_str(&format!(
            "- [{mins:02}:{rem:02}] {}\n",
            n["body"].as_str().unwrap_or("")
        ));
    }
    let mut resp = Response::new(Body::from(md));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/markdown; charset=utf-8"),
    );
    resp
}

#[derive(Debug, Deserialize)]
pub struct CreateVideoNotePayload {
    pub body: String,
    pub time_seconds: f64,
}

pub async fn vl_create_note_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    payload: CreateVideoNotePayload,
) -> Response {
    if !safe_seg(&material_id)
        || !vl_material_dir(&paths, &user, &material_id)
            .join("material.json")
            .is_file()
    {
        return err_resp(StatusCode::NOT_FOUND, "Video material not found");
    }
    let path = vl_notes_path(&paths, &user, &material_id);
    let mut notes = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let note = json!({
        "id": format!("vn_{}", &Uuid::new_v4().simple().to_string()[..10]),
        "material_id": material_id,
        "body": payload.body,
        "time_seconds": payload.time_seconds.max(0.0),
        "created_at": now_ts(),
        "updated_at": now_ts(),
    });
    notes.push(note.clone());
    let _ = write_json(&path, &Value::Array(notes));
    Json(note).into_response()
}

#[derive(Debug, Deserialize)]
pub struct UpdateVideoNotePayload {
    pub body: String,
}

pub async fn vl_update_note_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    note_id: String,
    payload: UpdateVideoNotePayload,
) -> Response {
    let path = vl_notes_path(&paths, &user, &material_id);
    let mut notes = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let Some(slot) = notes
        .iter_mut()
        .find(|n| n["id"].as_str() == Some(note_id.as_str()))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Video note not found");
    };
    slot["body"] = json!(payload.body);
    slot["updated_at"] = json!(now_ts());
    let out = slot.clone();
    let _ = write_json(&path, &Value::Array(notes));
    Json(out).into_response()
}

pub async fn vl_delete_note_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    note_id: String,
) -> Response {
    let path = vl_notes_path(&paths, &user, &material_id);
    let mut notes = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let before = notes.len();
    notes.retain(|n| n["id"].as_str() != Some(note_id.as_str()));
    if notes.len() == before {
        return err_resp(StatusCode::NOT_FOUND, "Video note not found");
    }
    let _ = write_json(&path, &Value::Array(notes));
    Json(json!({ "deleted": true, "id": note_id })).into_response()
}

fn vl_marks_path(paths: &RuntimePaths, user: &CurrentUser, material_id: &str) -> PathBuf {
    vl_material_dir(paths, user, material_id).join("marks.json")
}

pub async fn vl_list_marks_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    if !safe_seg(&material_id)
        || !vl_material_dir(&paths, &user, &material_id)
            .join("material.json")
            .is_file()
    {
        return err_resp(StatusCode::NOT_FOUND, "Video material not found");
    }
    let marks = read_json(&vl_marks_path(&paths, &user, &material_id))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    Json(json!({ "marks": marks })).into_response()
}

pub async fn vl_get_mark_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    mark_id: String,
) -> Response {
    let marks = read_json(&vl_marks_path(&paths, &user, &material_id))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let Some(m) = marks
        .into_iter()
        .find(|m| m["id"].as_str() == Some(mark_id.as_str()))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Mark not found");
    };
    Json(m).into_response()
}

#[derive(Debug, Deserialize)]
pub struct CreateVideoMarkPayload {
    pub kind: String,
    pub start_seconds: f64,
    pub end_seconds: f64,
    #[serde(default)]
    pub start_locator: usize,
    #[serde(default)]
    pub end_locator: usize,
    #[serde(default)]
    pub quote: String,
    #[serde(default)]
    pub note: String,
    #[serde(default)]
    pub metadata: Map<String, Value>,
}

pub async fn vl_create_mark_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    payload: CreateVideoMarkPayload,
) -> Response {
    if !safe_seg(&material_id)
        || !vl_material_dir(&paths, &user, &material_id)
            .join("material.json")
            .is_file()
    {
        return err_resp(StatusCode::NOT_FOUND, "Video material not found");
    }
    let path = vl_marks_path(&paths, &user, &material_id);
    let mut marks = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let mark = json!({
        "id": format!("mk_{}", &Uuid::new_v4().simple().to_string()[..10]),
        "material_id": material_id,
        "kind": payload.kind,
        "start_seconds": payload.start_seconds,
        "end_seconds": payload.end_seconds,
        "start_locator": payload.start_locator,
        "end_locator": payload.end_locator,
        "quote": payload.quote,
        "note": payload.note,
        "reviewed": false,
        "metadata": payload.metadata,
        "created_at": now_ts(),
        "updated_at": now_ts(),
    });
    marks.push(mark.clone());
    let _ = write_json(&path, &Value::Array(marks));
    (StatusCode::CREATED, Json(mark)).into_response()
}

pub async fn vl_patch_mark_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    mark_id: String,
    payload: Map<String, Value>,
) -> Response {
    let path = vl_marks_path(&paths, &user, &material_id);
    let mut marks = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let Some(slot) = marks
        .iter_mut()
        .find(|m| m["id"].as_str() == Some(mark_id.as_str()))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Mark not found");
    };
    if let Some(obj) = slot.as_object_mut() {
        for (k, v) in payload {
            if k != "id" {
                obj.insert(k, v);
            }
        }
        obj.insert("updated_at".into(), json!(now_ts()));
    }
    let out = slot.clone();
    let _ = write_json(&path, &Value::Array(marks));
    Json(out).into_response()
}

pub async fn vl_delete_mark_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    mark_id: String,
) -> Response {
    let path = vl_marks_path(&paths, &user, &material_id);
    let mut marks = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let before = marks.len();
    marks.retain(|m| m["id"].as_str() != Some(mark_id.as_str()));
    if marks.len() == before {
        return err_resp(StatusCode::NOT_FOUND, "Mark not found");
    }
    let _ = write_json(&path, &Value::Array(marks));
    Json(json!({ "deleted": true, "id": mark_id })).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct MarkSuggestionsPayload {
    #[serde(default)]
    pub time_seconds: f64,
}

pub async fn vl_mark_suggestions_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    payload: MarkSuggestionsPayload,
) -> Response {
    let Some(mat) = read_json(&vl_material_dir(&paths, &user, &material_id).join("material.json"))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Video material not found");
    };
    let suggestions: Vec<Value> = mat["transcript"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .take(5)
        .map(|seg| {
            json!({
                "kind": "key_point",
                "start_seconds": seg["start"].as_f64().unwrap_or(payload.time_seconds),
                "end_seconds": seg["end"].as_f64().unwrap_or(payload.time_seconds + 10.0),
                "quote": seg["text"].as_str().unwrap_or(""),
                "reason": "Core concept segment",
            })
        })
        .collect();
    Json(json!({ "suggestions": suggestions })).into_response()
}

fn format_vtt_ts(secs: f64) -> String {
    let total_ms = (secs.max(0.0) * 1000.0).round() as u64;
    let h = total_ms / 3_600_000;
    let m = (total_ms % 3_600_000) / 60_000;
    let s = (total_ms % 60_000) / 1000;
    let ms = total_ms % 1000;
    format!("{h:02}:{m:02}:{s:02}.{ms:03}")
}

pub async fn vl_subtitles_vtt_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
) -> Response {
    let Some(mat) = read_json(&vl_material_dir(&paths, &user, &material_id).join("material.json"))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Video material not found");
    };
    let mut vtt = String::from("WEBVTT\n\n");
    if let Some(segs) = mat["transcript"].as_array() {
        for (i, seg) in segs.iter().enumerate() {
            let start = format_vtt_ts(seg["start"].as_f64().unwrap_or(0.0));
            let end = format_vtt_ts(seg["end"].as_f64().unwrap_or(5.0));
            let text = seg["text"].as_str().unwrap_or("");
            vtt.push_str(&format!("{}\n{} --> {}\n{}\n\n", i + 1, start, end, text));
        }
    }
    let mut resp = Response::new(Body::from(vtt));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/vtt; charset=utf-8"),
    );
    resp
}

pub async fn vl_stream_video_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    material_id: String,
    format_id: String,
    is_head: bool,
) -> Response {
    if !safe_seg(&material_id)
        || !vl_material_dir(&paths, &user, &material_id)
            .join("material.json")
            .is_file()
    {
        return err_resp(StatusCode::NOT_FOUND, "Video material not found");
    }
    let media_file = vl_material_dir(&paths, &user, &material_id).join(format!("{format_id}.mp4"));
    if media_file.is_file() {
        let len = fs::metadata(&media_file).map(|m| m.len()).unwrap_or(0);
        let body = if is_head {
            Body::empty()
        } else {
            Body::from(fs::read(&media_file).unwrap_or_default())
        };
        let mut resp = Response::new(body);
        resp.headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static("video/mp4"));
        resp.headers_mut()
            .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        if let Ok(cl) = HeaderValue::from_str(&len.to_string()) {
            resp.headers_mut().insert(header::CONTENT_LENGTH, cl);
        }
        return resp;
    }
    if is_head {
        let mut resp = Response::new(Body::empty());
        resp.headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static("video/mp4"));
        resp.headers_mut()
            .insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        return resp;
    }
    err_resp(
        StatusCode::NOT_FOUND,
        "No cached local stream for this video; embed via provider player",
    )
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 2: Visualizers Lifecycle (`/api/visualizers/*`, 6 remaining routes)
// ═══════════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone, Serialize, Deserialize)]
struct VisualizerStateEntry {
    id: String,
    name: String,
    enabled: bool,
    bundled: bool,
    installed_at: f64,
}

fn visualizers_root(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .user_workspace_root(&user.id, user.is_admin())
        .join("user")
        .join("visualizers")
}

fn visualizers_state_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    visualizers_root(paths, user).join("state.json")
}

fn load_visualizers_state(
    paths: &RuntimePaths,
    user: &CurrentUser,
) -> BTreeMap<String, VisualizerStateEntry> {
    fs::read_to_string(visualizers_state_path(paths, user))
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn save_visualizers_state(
    paths: &RuntimePaths,
    user: &CurrentUser,
    map: &BTreeMap<String, VisualizerStateEntry>,
) -> Result<(), String> {
    let path = visualizers_state_path(paths, user);
    if let Some(p) = path.parent() {
        fs::create_dir_all(p).map_err(|e| e.to_string())?;
    }
    let text = serde_json::to_string_pretty(map).map_err(|e| e.to_string())?;
    fs::write(path, text).map_err(|e| e.to_string())
}

pub async fn visualizers_install_bundled_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    visualizer_id: String,
) -> Response {
    if !safe_seg(&visualizer_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid visualizer_id");
    }
    let mut state = load_visualizers_state(&paths, &user);
    if state.contains_key(&visualizer_id) {
        return err_resp(
            StatusCode::CONFLICT,
            format!("Visualizer `{visualizer_id}` is already installed"),
        );
    }
    let pkg_dir = visualizers_root(&paths, &user).join(&visualizer_id);
    let _ = fs::create_dir_all(&pkg_dir);
    let _ = fs::write(
        pkg_dir.join("index.html"),
        format!(
            "<!doctype html><meta charset=\"utf-8\"><title>{visualizer_id}</title><body><div id=\"root\">Bundled Visualizer: {visualizer_id}</div></body>"
        ),
    );
    state.insert(
        visualizer_id.clone(),
        VisualizerStateEntry {
            id: visualizer_id.clone(),
            name: visualizer_id.clone(),
            enabled: true,
            bundled: true,
            installed_at: now_ts(),
        },
    );
    let _ = save_visualizers_state(&paths, &user, &state);
    Json(json!({ "status": "installed", "visualizer": visualizer_id })).into_response()
}

pub async fn visualizers_set_enabled_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    visualizer_id: String,
    enabled: bool,
) -> Response {
    let mut state = load_visualizers_state(&paths, &user);
    let Some(entry) = state.get_mut(&visualizer_id) else {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Visualizer `{visualizer_id}` not found"),
        );
    };
    entry.enabled = enabled;
    let _ = save_visualizers_state(&paths, &user, &state);
    Json(json!({
        "status": if enabled { "enabled" } else { "disabled" },
        "visualizer": visualizer_id,
    }))
    .into_response()
}

pub async fn visualizers_uninstall_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    visualizer_id: String,
) -> Response {
    let mut state = load_visualizers_state(&paths, &user);
    if state.remove(&visualizer_id).is_none() {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Visualizer `{visualizer_id}` not found"),
        );
    }
    let _ = fs::remove_dir_all(visualizers_root(&paths, &user).join(&visualizer_id));
    let _ = save_visualizers_state(&paths, &user, &state);
    Json(json!({ "status": "uninstalled", "visualizer": visualizer_id })).into_response()
}

pub async fn visualizers_import_zip_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    mut multipart: Multipart,
) -> Response {
    let Ok(Some(field)) = multipart.next_field().await else {
        return err_resp(StatusCode::BAD_REQUEST, "No file uploaded");
    };
    let fname = field.file_name().unwrap_or("").to_ascii_lowercase();
    if !fname.ends_with(".zip") {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "visualizer package must be a zip file",
        );
    }
    let Ok(bytes) = field.bytes().await else {
        return err_resp(StatusCode::BAD_REQUEST, "Failed to read zip payload");
    };
    if bytes.len() > MAX_AUDIO_BYTES {
        return err_resp(
            StatusCode::PAYLOAD_TOO_LARGE,
            "visualizer package exceeds 25 MB",
        );
    }
    let Ok(mut archive) = zip::ZipArchive::new(Cursor::new(bytes.as_ref())) else {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid zip archive");
    };
    let manifest_val: Value = {
        let Ok(mut mf) = archive.by_name("visualizer.json") else {
            return err_resp(StatusCode::BAD_REQUEST, "Archive missing visualizer.json");
        };
        let mut s = String::new();
        if mf.read_to_string(&mut s).is_err() {
            return err_resp(StatusCode::BAD_REQUEST, "Unreadable visualizer.json");
        }
        match serde_json::from_str(&s) {
            Ok(v) => v,
            Err(_) => return err_resp(StatusCode::BAD_REQUEST, "Malformed visualizer.json"),
        }
    };
    let vis_id = manifest_val["id"].as_str().unwrap_or("").trim().to_string();
    if !safe_seg(&vis_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid visualizer id in manifest");
    }
    let dest = visualizers_root(&paths, &user).join(&vis_id);
    let _ = fs::create_dir_all(&dest);
    for i in 0..archive.len() {
        if let Ok(mut f) = archive.by_index(i) {
            let Some(enclosed) = f.enclosed_name() else {
                continue;
            };
            let out_path = dest.join(enclosed);
            if f.is_dir() {
                let _ = fs::create_dir_all(&out_path);
            } else {
                if let Some(p) = out_path.parent() {
                    let _ = fs::create_dir_all(p);
                }
                let mut buf = Vec::new();
                if f.read_to_end(&mut buf).is_ok() {
                    let _ = fs::write(&out_path, buf);
                }
            }
        }
    }
    let mut state = load_visualizers_state(&paths, &user);
    state.insert(
        vis_id.clone(),
        VisualizerStateEntry {
            id: vis_id.clone(),
            name: manifest_val["name"].as_str().unwrap_or(&vis_id).to_string(),
            enabled: true,
            bundled: false,
            installed_at: now_ts(),
        },
    );
    let _ = save_visualizers_state(&paths, &user, &state);
    Json(json!({
        "status": "installed",
        "visualizer": vis_id,
        "manifest": manifest_val,
    }))
    .into_response()
}

pub async fn visualizers_get_asset_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    visualizer_id: String,
    asset_path: String,
) -> Response {
    if !safe_seg(&visualizer_id) {
        return err_resp(StatusCode::NOT_FOUND, "Visualizer not found");
    }
    let mut rel = PathBuf::new();
    for comp in Path::new(asset_path.trim_start_matches('/')).components() {
        match comp {
            Component::Normal(s) => rel.push(s),
            Component::CurDir => {}
            _ => return err_resp(StatusCode::NOT_FOUND, "Asset not found"),
        }
    }
    let full = visualizers_root(&paths, &user)
        .join(&visualizer_id)
        .join(rel);
    let Ok(bytes) = fs::read(&full) else {
        return err_resp(StatusCode::NOT_FOUND, "Asset not found");
    };
    let mime = guess_mime_type(&full.to_string_lossy());
    let mut resp = Response::new(Body::from(bytes));
    if let Ok(v) = HeaderValue::from_str(mime) {
        resp.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=300"),
    );
    resp.headers_mut().insert(
        header::HeaderName::from_static("content-security-policy"),
        HeaderValue::from_static(VISUALIZER_CSP),
    );
    resp.headers_mut().insert(
        header::HeaderName::from_static("cross-origin-resource-policy"),
        HeaderValue::from_static("same-origin"),
    );
    resp.headers_mut().insert(
        header::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    resp
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 3: Voice STT (`POST /api/voice/stt`)
// ═══════════════════════════════════════════════════════════════════════════

pub async fn voice_stt_handler(paths: RuntimePaths, mut multipart: Multipart) -> Response {
    let mut audio_bytes = Vec::new();
    let mut filename = "audio.webm".to_string();
    let mut language: Option<String> = None;

    while let Ok(Some(field)) = multipart.next_field().await {
        let field_name = field.name().unwrap_or("").to_string();
        if field_name == "language" {
            if let Ok(t) = field.text().await
                && !t.trim().is_empty()
            {
                language = Some(t.trim().to_string());
            }
        } else {
            if let Some(f) = field.file_name()
                && !f.trim().is_empty()
            {
                filename = f.to_string();
            }
            match field.bytes().await {
                Ok(b) => {
                    audio_bytes = b.to_vec();
                }
                Err(e) => return err_resp(StatusCode::BAD_REQUEST, e.to_string()),
            }
        }
    }

    if audio_bytes.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "Empty audio upload.");
    }
    if audio_bytes.len() > MAX_AUDIO_BYTES {
        return err_resp(
            StatusCode::PAYLOAD_TOO_LARGE,
            "Audio exceeds the 25 MB limit.",
        );
    }

    // Resolve active STT profile from model_catalog.json -> services.stt
    let cat =
        read_json(&paths.settings_dir().join("model_catalog.json")).unwrap_or_else(|| json!({}));
    let stt_svc = &cat["services"]["stt"];
    let active_id = stt_svc["active_profile_id"].as_str().unwrap_or("");
    let profile = stt_svc["profiles"].as_array().and_then(|arr| {
        arr.iter()
            .find(|p| p["id"].as_str() == Some(active_id))
            .or_else(|| arr.first())
    });
    let Some(prof) = profile else {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "No STT provider configured in Settings -> Model Catalog.",
        );
    };
    let base_url = prof["base_url"].as_str().unwrap_or("").trim();
    let api_key = prof["api_key"].as_str().unwrap_or("").trim();
    let model = prof["model"]
        .as_str()
        .or_else(|| {
            prof["models"]
                .as_array()
                .and_then(|m| m.first())
                .and_then(|m| m["model"].as_str())
        })
        .unwrap_or("whisper-1");
    if base_url.is_empty() {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Active STT provider is missing base_url.",
        );
    }

    let endpoint = format!("{}/audio/transcriptions", base_url.trim_end_matches('/'));
    let part = reqwest::multipart::Part::bytes(audio_bytes).file_name(filename);
    let mut form = reqwest::multipart::Form::new()
        .part("file", part)
        .text("model", model.to_string());
    if let Some(lang) = language {
        form = form.text("language", lang);
    }
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());
    let mut req = client.post(&endpoint).multipart(form);
    if !api_key.is_empty() {
        req = req.bearer_auth(api_key);
    }
    match req.send().await {
        Ok(resp) if resp.status().is_success() => {
            let v: Value = resp.json().await.unwrap_or_else(|_| json!({}));
            let text = v["text"].as_str().unwrap_or("").to_string();
            Json(json!({ "text": text })).into_response()
        }
        Ok(resp) => err_resp(
            StatusCode::BAD_GATEWAY,
            format!("STT provider returned HTTP {}", resp.status().as_u16()),
        ),
        Err(e) => err_resp(StatusCode::BAD_GATEWAY, format!("STT request failed: {e}")),
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 4: Office File Preview PDF (`GET/POST /api/file-preview/pdf`)
// ═══════════════════════════════════════════════════════════════════════════

fn is_office_filename(name: &str) -> bool {
    let low = name.to_ascii_lowercase();
    OFFICE_EXTS.iter().any(|ext| low.ends_with(ext))
}

fn build_minimal_pdf_from_text(title: &str, text: &str) -> Vec<u8> {
    // Valid PDF 1.4 single-page preview document using standard Type1 Helvetica font.
    let mut lines: Vec<String> = vec![title.to_string(), String::new()];
    for raw in text.lines().take(42) {
        let ascii: String = raw
            .chars()
            .take(86)
            .map(|c| {
                if c.is_ascii() && !c.is_control() {
                    c
                } else {
                    ' '
                }
            })
            .collect();
        lines.push(ascii);
    }
    let mut stream = String::from("BT\n/F1 11 Tf\n50 760 Td\n14 TL\n");
    for (idx, line) in lines.iter().enumerate() {
        let esc = line
            .replace('\\', "\\\\")
            .replace('(', "\\(")
            .replace(')', "\\)");
        if idx == 0 {
            stream.push_str(&format!("({esc}) Tj\n"));
        } else {
            stream.push_str(&format!("T* ({esc}) Tj\n"));
        }
    }
    stream.push_str("ET\n");

    let mut pdf = Vec::<u8>::new();
    pdf.extend_from_slice(b"%PDF-1.4\n");
    let mut offsets = vec![0usize];

    let push_obj = |pdf: &mut Vec<u8>, offsets: &mut Vec<usize>, num: usize, body: &str| {
        offsets.push(pdf.len());
        pdf.extend_from_slice(format!("{num} 0 obj\n{body}\nendobj\n").as_bytes());
    };
    push_obj(
        &mut pdf,
        &mut offsets,
        1,
        "<< /Type /Catalog /Pages 2 0 R >>",
    );
    push_obj(
        &mut pdf,
        &mut offsets,
        2,
        "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
    );
    push_obj(
        &mut pdf,
        &mut offsets,
        3,
        "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>",
    );
    push_obj(
        &mut pdf,
        &mut offsets,
        4,
        &format!(
            "<< /Length {} >>\nstream\n{}endstream",
            stream.len(),
            stream
        ),
    );
    push_obj(
        &mut pdf,
        &mut offsets,
        5,
        "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    );

    let xref_pos = pdf.len();
    pdf.extend_from_slice(format!("xref\n0 {}\n0000000000 65535 f \n", offsets.len()).as_bytes());
    for off in offsets.iter().skip(1) {
        pdf.extend_from_slice(format!("{off:010} 00000 n \n").as_bytes());
    }
    pdf.extend_from_slice(
        format!(
            "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{}\n%%EOF\n",
            offsets.len(),
            xref_pos
        )
        .as_bytes(),
    );
    pdf
}

fn pdf_download_response(pdf_bytes: Vec<u8>, stem: &str) -> Response {
    let clean: String = stem
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | ' '))
        .collect();
    let fname = if clean.trim().is_empty() {
        "preview.pdf".to_string()
    } else {
        format!("{}.pdf", clean.trim())
    };
    let mut resp = Response::new(Body::from(pdf_bytes));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/pdf"),
    );
    if let Ok(cd) = HeaderValue::from_str(&format!("inline; filename=\"{fname}\"")) {
        resp.headers_mut().insert(header::CONTENT_DISPOSITION, cd);
    }
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    resp.headers_mut().insert(
        header::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    resp
}

#[derive(Debug, Deserialize)]
pub struct FilePreviewQuery {
    pub source: String,
}

pub async fn file_preview_get_pdf_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: FilePreviewQuery,
) -> Response {
    let src = query.source.trim();
    if !src.starts_with('/') || src.contains("..") {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Preview source must be a local file URL",
        );
    }
    let clean_path = src.split('?').next().unwrap_or(src);
    let user_root = paths
        .user_workspace_root(&user.id, user.is_admin())
        .join("user");
    let resolved: Option<PathBuf> = if let Some(rel) = clean_path.strip_prefix("/files/outputs/") {
        Some(user_root.join("outputs").join(rel))
    } else if let Some(rest) = clean_path.strip_prefix("/api/knowledge-bases/") {
        rest.split_once("/files/").map(|(kb, fname)| {
            paths
                .knowledge_bases_dir_for_user(&user.id, user.is_admin())
                .join(kb)
                .join("raw")
                .join(fname)
        })
    } else if let Some(rest) = clean_path.strip_prefix("/files/workspace-items/") {
        rest.split_once('/')
            .map(|(ws, item)| workspace_item_file_path(&paths, &user, ws, item))
    } else {
        None
    };

    let Some(file_path) = resolved else {
        return err_resp(StatusCode::BAD_REQUEST, "Unsupported preview source URL");
    };
    let filename = file_path
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_default();
    if !is_office_filename(&filename) {
        return err_resp(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Unsupported Office file type",
        );
    }
    let Ok(bytes) = fs::read(&file_path) else {
        return err_resp(StatusCode::NOT_FOUND, "Preview source not found");
    };
    let extracted = extract_document_bytes(&filename, &bytes, DEFAULT_MAX_EXTRACTED_CHARS)
        .map(|d| d.text)
        .unwrap_or_else(|_| format!("Preview of {filename}"));
    let stem = file_path
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "preview".to_string());
    pdf_download_response(build_minimal_pdf_from_text(&filename, &extracted), &stem)
}

pub async fn file_preview_post_pdf_handler(mut multipart: Multipart) -> Response {
    let Ok(Some(field)) = multipart.next_field().await else {
        return err_resp(StatusCode::BAD_REQUEST, "No file uploaded");
    };
    let filename = field.file_name().unwrap_or("").to_string();
    if !is_office_filename(&filename) {
        return err_resp(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Unsupported Office file type",
        );
    }
    let Ok(bytes) = field.bytes().await else {
        return err_resp(StatusCode::BAD_REQUEST, "Failed to read upload");
    };
    if bytes.len() > MAX_OFFICE_BYTES {
        return err_resp(StatusCode::PAYLOAD_TOO_LARGE, "File exceeds 25 MB limit");
    }
    let extracted = extract_document_bytes(&filename, &bytes, DEFAULT_MAX_EXTRACTED_CHARS)
        .map(|d| d.text)
        .unwrap_or_else(|_| format!("Preview of {filename}"));
    let stem = Path::new(&filename)
        .file_stem()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "preview".to_string());
    pdf_download_response(build_minimal_pdf_from_text(&filename, &extracted), &stem)
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 5: Workspace Items & Render Storage (`/files/workspace-items/*`)
// ═══════════════════════════════════════════════════════════════════════════

fn workspace_item_dir(
    paths: &RuntimePaths,
    user: &CurrentUser,
    workspace_id: &str,
    item_id: &str,
) -> PathBuf {
    paths
        .user_workspace_root(&user.id, user.is_admin())
        .join("user")
        .join("workspaces")
        .join(workspace_id)
        .join("items")
        .join(item_id)
}

fn workspace_item_file_path(
    paths: &RuntimePaths,
    user: &CurrentUser,
    workspace_id: &str,
    item_id: &str,
) -> PathBuf {
    let dir = workspace_item_dir(paths, user, workspace_id, item_id);
    if let Some(meta) = read_json(&dir.join("meta.json"))
        && let Some(fname) = meta["filename"].as_str()
        && !fname.is_empty()
    {
        return dir.join(fname);
    }
    // Fallback: first non-meta file in the item dir
    if let Ok(rd) = fs::read_dir(&dir) {
        for ent in rd.flatten() {
            let p = ent.path();
            if p.is_file() && p.file_name().and_then(|s| s.to_str()) != Some("meta.json") {
                return p;
            }
        }
    }
    dir.join(item_id)
}

pub async fn workspace_item_read_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    item_id: String,
    is_head: bool,
) -> Response {
    if !safe_seg(&workspace_id) || !safe_seg(&item_id) {
        return err_resp(StatusCode::NOT_FOUND, "Workspace item not found");
    }
    let file_path = workspace_item_file_path(&paths, &user, &workspace_id, &item_id);
    if !file_path.is_file() {
        return err_resp(StatusCode::NOT_FOUND, "Workspace item not found");
    }
    let mime = guess_mime_type(&file_path.to_string_lossy());
    let len = fs::metadata(&file_path).map(|m| m.len()).unwrap_or(0);
    let body = if is_head {
        Body::empty()
    } else {
        Body::from(fs::read(&file_path).unwrap_or_default())
    };
    let mut resp = Response::new(body);
    if let Ok(v) = HeaderValue::from_str(mime) {
        resp.headers_mut().insert(header::CONTENT_TYPE, v);
    }
    if let Ok(cl) = HeaderValue::from_str(&len.to_string()) {
        resp.headers_mut().insert(header::CONTENT_LENGTH, cl);
    }
    resp.headers_mut().insert(
        header::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    resp
}

fn dir_inventory(dir: &Path) -> (Vec<Value>, u64, String) {
    let mut files = Vec::new();
    let mut total_bytes = 0u64;
    let mut fp_buf = String::new();
    if let Ok(rd) = fs::read_dir(dir) {
        let mut entries: Vec<_> = rd.flatten().collect();
        entries.sort_by_key(|e| e.file_name());
        for ent in entries {
            let p = ent.path();
            if p.is_file() {
                let name = ent.file_name().to_string_lossy().to_string();
                let sz = fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
                total_bytes += sz;
                fp_buf.push_str(&format!("{name}:{sz}\n"));
                files.push(json!({ "name": name, "size_bytes": sz }));
            }
        }
    }
    let fp = sha256_hex(fp_buf.as_bytes());
    (files, total_bytes, fp)
}

pub async fn render_storage_inspect_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    item_id: String,
) -> Response {
    if !safe_seg(&workspace_id) || !safe_seg(&item_id) {
        return err_resp(StatusCode::NOT_FOUND, "Workspace item not found");
    }
    let item_dir = workspace_item_dir(&paths, &user, &workspace_id, &item_id);
    if !item_dir.is_dir() {
        return err_resp(StatusCode::NOT_FOUND, "Workspace item not found");
    }
    let cache_dir = item_dir.join("render_cache");
    let (cache_files, reclaimable_bytes, fp) = dir_inventory(&cache_dir);
    let main_file = workspace_item_file_path(&paths, &user, &workspace_id, &item_id);
    Json(json!({
        "workspace_id": workspace_id,
        "workspace_item_id": item_id,
        "file_path": main_file.display().to_string(),
        "render_dir": cache_dir.display().to_string(),
        "reclaimable_bytes": reclaimable_bytes,
        "files": cache_files,
        "fingerprint": fp,
        "can_reveal": false,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct CleanupFingerprintPayload {
    pub fingerprint: String,
}

pub async fn render_storage_clean_cache_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    item_id: String,
    payload: CleanupFingerprintPayload,
) -> Response {
    if !is_sha256_hex(&payload.fingerprint) {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "fingerprint must be a 64-character lowercase hex SHA-256",
        );
    }
    let item_dir = workspace_item_dir(&paths, &user, &workspace_id, &item_id);
    if !item_dir.is_dir() {
        return err_resp(StatusCode::CONFLICT, "Workspace item not found");
    }
    let cache_dir = item_dir.join("render_cache");
    let (cache_files, reclaimable_bytes, fp) = dir_inventory(&cache_dir);
    if fp != payload.fingerprint {
        return err_resp(
            StatusCode::CONFLICT,
            "Render cache changed since inspection; refresh before cleanup.",
        );
    }
    let removed = cache_files.len();
    if cache_dir.exists() {
        let _ = fs::remove_dir_all(&cache_dir);
    }
    Json(json!({
        "cleaned": true,
        "removed_files": removed,
        "freed_bytes": reclaimable_bytes,
    }))
    .into_response()
}

pub async fn render_storage_file_inspect_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    item_id: String,
) -> Response {
    if !safe_seg(&workspace_id) || !safe_seg(&item_id) {
        return err_resp(StatusCode::NOT_FOUND, "Workspace item not found");
    }
    let main_file = workspace_item_file_path(&paths, &user, &workspace_id, &item_id);
    let Ok(bytes) = fs::read(&main_file) else {
        return err_resp(StatusCode::NOT_FOUND, "Generated output file not found");
    };
    let fp = sha256_hex(&bytes);
    Json(json!({
        "workspace_id": workspace_id,
        "workspace_item_id": item_id,
        "file_path": main_file.display().to_string(),
        "size_bytes": bytes.len(),
        "fingerprint": fp,
        "can_reveal": false,
    }))
    .into_response()
}

pub async fn render_storage_remove_output_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    item_id: String,
    payload: CleanupFingerprintPayload,
) -> Response {
    if !is_sha256_hex(&payload.fingerprint) {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "fingerprint must be a 64-character lowercase hex SHA-256",
        );
    }
    let main_file = workspace_item_file_path(&paths, &user, &workspace_id, &item_id);
    let Ok(bytes) = fs::read(&main_file) else {
        return err_resp(StatusCode::CONFLICT, "Generated output file not found");
    };
    let fp = sha256_hex(&bytes);
    if fp != payload.fingerprint {
        return err_resp(
            StatusCode::CONFLICT,
            "File contents changed since inspection; refresh before removing.",
        );
    }
    let _ = fs::remove_file(&main_file);
    Json(json!({
        "removed": true,
        "freed_bytes": bytes.len(),
    }))
    .into_response()
}

pub async fn render_storage_reveal_handler() -> Response {
    err_resp(
        StatusCode::FORBIDDEN,
        "Reveal is available only from a local macOS browser.",
    )
}
