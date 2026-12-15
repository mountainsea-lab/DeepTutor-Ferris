//! Phase 5A native Auth Profile / Avatar / User Management and Multi-User Grants / Guardianships.
//!
//! Persists directly to Python's exact `data/system/auth/` layout:
//! - `data/system/auth/users.json`
//! - `data/system/auth/avatars/<user_id>.{png,jpg,webp}`
//! - `data/system/auth/grants/<user_id>.json`
//! - `data/system/auth/guardians.json`
//!
//! Routes handled natively (28 routes):
//! - Auth profile & self-service (8):
//!   - `GET /api/auth/profile`
//!   - `PUT /api/auth/profile`
//!   - `PUT /api/auth/profile/avatar`
//!   - `DELETE /api/auth/profile/avatar`
//!   - `GET /api/auth/avatar/{user_id}`
//!   - `PUT /api/auth/profile/password`
//!   - `GET /api/auth/profile/learner-profile`
//!   - `PUT /api/auth/profile/learner-profile`
//! - Auth admin user management (8):
//!   - `GET /api/auth/users`
//!   - `POST /api/auth/users`
//!   - `DELETE /api/auth/users/{username}`
//!   - `POST /api/auth/users/batch-delete`
//!   - `PUT /api/auth/users/{username}/role`
//!   - `PUT /api/auth/users/{username}/password`
//!   - `GET /api/auth/users/{username}/learner-profile`
//!   - `PUT /api/auth/users/{username}/learner-profile`
//! - Multi-User resources, grants, book permissions & guardianships (12):
//!   - `GET /api/multi-user/users`
//!   - `GET /api/multi-user/admin/resources`
//!   - `GET /api/multi-user/admin/books`
//!   - `GET /api/multi-user/guardians`
//!   - `POST /api/multi-user/guardians`
//!   - `DELETE /api/multi-user/guardians/{relationship_id}`
//!   - `GET /api/multi-user/me/guardianships`
//!   - `DELETE /api/multi-user/me/guardianships/{relationship_id}`
//!   - `GET /api/multi-user/users/{user_id}/grants`
//!   - `PUT /api/multi-user/users/{user_id}/grants`
//!   - `GET /api/multi-user/users/{user_id}/book-permission`
//!   - `PUT /api/multi-user/users/{user_id}/book-permission`

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::Multipart;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::{AuthService, CurrentUser, LOCAL_ADMIN_ID};
use deeptutor_config::{RuntimePaths, USER_TOGGLEABLE_TOOL_NAMES};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::settings_routes::redact_catalog_secrets;

const AVATAR_MAX_BYTES: usize = 1024 * 1024;

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn require_admin(user: &CurrentUser) -> Result<(), Response> {
    if user.is_admin() {
        Ok(())
    } else {
        Err(err_resp(StatusCode::FORBIDDEN, "Admin access required"))
    }
}

fn now_utc_iso() -> String {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let hour = rem / 3600;
    let minute = (rem % 3600) / 60;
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
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}Z")
}

fn is_valid_user_id(uid: &str) -> bool {
    !uid.is_empty()
        && uid.len() <= 64
        && uid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn is_valid_username(name: &str) -> bool {
    let b = name.as_bytes();
    b.len() >= 2
        && b.len() <= 64
        && b.iter()
            .all(|&c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.' | b'@'))
}

fn load_users_map(paths: &RuntimePaths) -> Map<String, Value> {
    let primary = paths.users_file();
    let target = if primary.is_file() {
        primary
    } else if paths.legacy_users_file().is_file() {
        paths.legacy_users_file()
    } else {
        return Map::new();
    };
    fs::read_to_string(&target)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default()
}

fn save_users_map(paths: &RuntimePaths, map: &Map<String, Value>) -> Result<(), String> {
    let target = paths.users_file();
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let tmp = target.with_extension("json.tmp");
    let raw =
        serde_json::to_string_pretty(&Value::Object(map.clone())).map_err(|e| e.to_string())?;
    fs::write(&tmp, raw).map_err(|e| e.to_string())?;
    fs::rename(&tmp, &target).map_err(|e| e.to_string())?;
    Ok(())
}

fn public_user_info(username: &str, rec: &Value) -> Value {
    let role = rec.get("role").and_then(Value::as_str).unwrap_or("user");
    let id = rec.get("id").and_then(Value::as_str).unwrap_or(username);
    json!({
        "id": id,
        "username": username,
        "role": role,
        "is_admin": role == "admin",
        "preset": rec.get("preset").and_then(Value::as_str).unwrap_or("standard"),
        "avatar": rec.get("avatar").and_then(Value::as_str).unwrap_or(""),
        "disabled": rec.get("disabled").and_then(Value::as_bool).unwrap_or(false),
        "must_change_password": rec.get("must_change_password").and_then(Value::as_bool).unwrap_or(false),
        "created_at": rec.get("created_at").and_then(Value::as_str).unwrap_or(""),
    })
}

fn find_user_by_id<'a>(
    users: &'a Map<String, Value>,
    user_id: &str,
) -> Option<(&'a str, &'a Value)> {
    users.iter().find_map(|(uname, rec)| {
        if rec.get("id").and_then(Value::as_str) == Some(user_id) {
            Some((uname.as_str(), rec))
        } else {
            None
        }
    })
}

fn avatars_dir(paths: &RuntimePaths) -> PathBuf {
    paths.auth_dir().join("avatars")
}

fn find_avatar_file(paths: &RuntimePaths, user_id: &str) -> Option<(PathBuf, &'static str)> {
    let dir = avatars_dir(paths);
    for (ext, mime) in [
        ("png", "image/png"),
        ("jpg", "image/jpeg"),
        ("jpeg", "image/jpeg"),
        ("webp", "image/webp"),
    ] {
        let candidate = dir.join(format!("{user_id}.{ext}"));
        if candidate.is_file() {
            return Some((candidate, mime));
        }
    }
    None
}

fn delete_avatar_files(paths: &RuntimePaths, user_id: &str) {
    let dir = avatars_dir(paths);
    for ext in ["png", "jpg", "jpeg", "webp"] {
        let p = dir.join(format!("{user_id}.{ext}"));
        if p.is_file() {
            let _ = fs::remove_file(&p);
        }
    }
}

fn sniff_image_ext(bytes: &[u8]) -> Option<&'static str> {
    if bytes.len() >= 8 && &bytes[..8] == b"\x89PNG\r\n\x1a\n" {
        return Some("png");
    }
    if bytes.len() >= 3 && bytes[0] == 0xFF && bytes[1] == 0xD8 && bytes[2] == 0xFF {
        return Some("jpg");
    }
    if bytes.len() >= 12 && &bytes[..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return Some("webp");
    }
    None
}

// ── 1. Auth Profile & Self-Service ───────────────────────────────────────

pub async fn auth_get_profile_handler(
    paths: RuntimePaths,
    auth: AuthService,
    user: CurrentUser,
) -> Response {
    if !auth.auth_enabled() || user.id == LOCAL_ADMIN_ID {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Auth is disabled — profiles are not available.",
        );
    }
    let pb = auth.pocketbase_enabled();
    let res = tokio::task::spawn_blocking(move || {
        let users = load_users_map(&paths);
        if let Some(rec) = users.get(&user.username) {
            let mut info = public_user_info(&user.username, rec);
            if let Some(obj) = info.as_object_mut() {
                obj.insert("can_change_password".to_string(), Value::Bool(!pb));
            }
            info
        } else {
            json!({
                "id": user.id,
                "username": user.username,
                "role": user.role.as_str(),
                "is_admin": user.is_admin(),
                "preset": user.preset,
                "avatar": "",
                "created_at": "",
                "can_change_password": !pb,
            })
        }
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
pub struct UpdateProfilePayload {
    #[serde(default)]
    pub avatar: String,
}

pub async fn auth_put_profile_handler(
    paths: RuntimePaths,
    auth: AuthService,
    user: CurrentUser,
    payload: UpdateProfilePayload,
) -> Response {
    if !auth.auth_enabled() || user.id == LOCAL_ADMIN_ID {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Auth is disabled — profiles are not available.",
        );
    }
    let avatar = payload.avatar.trim().to_string();
    if !avatar.is_empty() && !avatar.starts_with("icon:") {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Only icon:<name>:<color> or empty avatar markers are accepted here.",
        );
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let mut users = load_users_map(&paths);
        let Some(rec) = users.get_mut(&user.username).and_then(Value::as_object_mut) else {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        };
        rec.insert("avatar".to_string(), Value::String(avatar.clone()));
        save_users_map(&paths, &users).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        if is_valid_user_id(&user.id) {
            delete_avatar_files(&paths, &user.id);
        }
        Ok(json!({ "ok": true, "avatar": avatar }))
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

pub async fn auth_upload_avatar_handler(
    paths: RuntimePaths,
    auth: AuthService,
    user: CurrentUser,
    mut multipart: Multipart,
) -> Response {
    if !auth.auth_enabled() || user.id == LOCAL_ADMIN_ID {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Auth is disabled — profiles are not available.",
        );
    }
    if !is_valid_user_id(&user.id) {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Cannot store an avatar for this account.",
        );
    }

    let mut data: Option<Vec<u8>> = None;
    while let Ok(Some(field)) = multipart.next_field().await {
        if field.name() == Some("file") {
            match field.bytes().await {
                Ok(b) => {
                    if b.len() > AVATAR_MAX_BYTES {
                        return err_resp(
                            StatusCode::PAYLOAD_TOO_LARGE,
                            "Avatar image is too large (max 1 MB).",
                        );
                    }
                    data = Some(b.to_vec());
                }
                Err(e) => {
                    return err_resp(
                        StatusCode::BAD_REQUEST,
                        format!("Failed to read avatar: {e}"),
                    );
                }
            }
            break;
        }
    }
    let Some(bytes) = data else {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Missing 'file' field.");
    };
    let Some(ext) = sniff_image_ext(&bytes) else {
        return err_resp(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Avatar must be a PNG, JPEG or WebP image.",
        );
    };

    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let mut users = load_users_map(&paths);
        let Some(rec) = users.get_mut(&user.username).and_then(Value::as_object_mut) else {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        };
        let prev = rec.get("avatar").and_then(Value::as_str).unwrap_or("");
        let version = prev
            .strip_prefix("img:")
            .and_then(|n| n.parse::<u64>().ok())
            .map_or(1, |n| n + 1);
        let marker = format!("img:{version}");

        delete_avatar_files(&paths, &user.id);
        let dir = avatars_dir(&paths);
        fs::create_dir_all(&dir).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        fs::write(dir.join(format!("{}.{ext}", user.id)), &bytes)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        rec.insert("avatar".to_string(), Value::String(marker.clone()));
        save_users_map(&paths, &users).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "ok": true, "avatar": marker }))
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

pub async fn auth_delete_avatar_handler(
    paths: RuntimePaths,
    auth: AuthService,
    user: CurrentUser,
) -> Response {
    if !auth.auth_enabled() || user.id == LOCAL_ADMIN_ID {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Auth is disabled — profiles are not available.",
        );
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        if is_valid_user_id(&user.id) {
            delete_avatar_files(&paths, &user.id);
        }
        let mut users = load_users_map(&paths);
        if let Some(rec) = users.get_mut(&user.username).and_then(Value::as_object_mut) {
            rec.insert("avatar".to_string(), Value::String(String::new()));
            save_users_map(&paths, &users)?;
        }
        Ok(json!({ "ok": true, "avatar": "" }))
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

pub async fn auth_get_avatar_handler(paths: RuntimePaths, user_id: String) -> Response {
    if !is_valid_user_id(&user_id) {
        return err_resp(StatusCode::NOT_FOUND, "Avatar not found");
    }
    let res = tokio::task::spawn_blocking(move || -> Option<(&'static str, Vec<u8>)> {
        let (path, mime) = find_avatar_file(&paths, &user_id)?;
        let bytes = fs::read(&path).ok()?;
        Some((mime, bytes))
    })
    .await;

    match res {
        Ok(Some((mime, bytes))) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, mime)
            .header(header::CONTENT_LENGTH, bytes.len().to_string())
            .header(header::CACHE_CONTROL, "private, max-age=86400")
            .header("x-content-type-options", "nosniff")
            .header(header::CONTENT_DISPOSITION, "inline")
            .body(Body::from(bytes))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
        Ok(None) => err_resp(StatusCode::NOT_FOUND, "Avatar not found"),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct ChangePasswordPayload {
    pub current_password: String,
    pub new_password: String,
}

pub async fn auth_change_password_handler(
    paths: RuntimePaths,
    auth: AuthService,
    user: CurrentUser,
    payload: ChangePasswordPayload,
) -> Response {
    if !auth.auth_enabled() || auth.pocketbase_enabled() || user.id == LOCAL_ADMIN_ID {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Password changes are only available for local authenticated accounts.",
        );
    }
    if payload.new_password.len() < 4 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Password must be at least 4 characters.",
        );
    }
    if payload.current_password == payload.new_password {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "New password must differ from the current password",
        );
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let mut users = load_users_map(&paths);
        let Some(rec) = users.get_mut(&user.username).and_then(Value::as_object_mut) else {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        };
        let hash = rec.get("hash").and_then(Value::as_str).unwrap_or("");
        if !bcrypt::verify(&payload.current_password, hash).unwrap_or(false) {
            return Err((
                StatusCode::BAD_REQUEST,
                "Current password is incorrect".to_string(),
            ));
        }
        let next_hash = bcrypt::hash(&payload.new_password, bcrypt::DEFAULT_COST)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        rec.insert("hash".to_string(), Value::String(next_hash));
        rec.insert("must_change_password".to_string(), Value::Bool(false));
        save_users_map(&paths, &users).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "ok": true }))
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

pub async fn auth_get_self_learner_profile_handler(
    paths: RuntimePaths,
    user: CurrentUser,
) -> Response {
    if user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Learner profile required");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let users = load_users_map(&paths);
        let Some(rec) = users.get(&user.username) else {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        };
        if rec
            .get("preset")
            .and_then(Value::as_str)
            .unwrap_or("standard")
            != "learner"
        {
            return Err((
                StatusCode::FORBIDDEN,
                "Learner profile required".to_string(),
            ));
        }
        Ok(json!({
            "learner_profile": rec.get("learner_profile").cloned().unwrap_or(Value::Null),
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

pub async fn auth_put_self_learner_profile_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: Value,
) -> Response {
    if user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Learner profile required");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let mut users = load_users_map(&paths);
        let Some(rec) = users.get_mut(&user.username).and_then(Value::as_object_mut) else {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        };
        if rec
            .get("preset")
            .and_then(Value::as_str)
            .unwrap_or("standard")
            != "learner"
        {
            return Err((
                StatusCode::FORBIDDEN,
                "Learner profile required".to_string(),
            ));
        }
        rec.insert("learner_profile".to_string(), payload.clone());
        save_users_map(&paths, &users).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "learner_profile": payload }))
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

// ── 2. Auth Admin User Management ────────────────────────────────────────

pub async fn auth_list_users_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || {
        let users = load_users_map(&paths);
        let mut list: Vec<Value> = users
            .iter()
            .map(|(uname, rec)| public_user_info(uname, rec))
            .collect();
        list.sort_by(|a, b| {
            a["username"]
                .as_str()
                .unwrap_or("")
                .cmp(b["username"].as_str().unwrap_or(""))
        });
        list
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

#[derive(Debug, Deserialize)]
pub struct AdminCreateUserPayload {
    pub username: String,
    pub password: String,
    #[serde(default = "default_user_role")]
    pub role: String,
    #[serde(default = "default_user_preset")]
    pub preset: String,
}

fn default_user_role() -> String {
    "user".to_string()
}
fn default_user_preset() -> String {
    "standard".to_string()
}

pub async fn auth_admin_create_user_handler(
    paths: RuntimePaths,
    auth: AuthService,
    user: CurrentUser,
    payload: AdminCreateUserPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if !auth.auth_enabled() {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Auth is disabled — user creation is not available.",
        );
    }
    let username = payload.username.trim().to_string();
    if !is_valid_username(&username) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid username.");
    }
    if payload.password.len() < 4 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Password must be at least 4 characters.",
        );
    }
    let role = match payload.role.trim() {
        "teacher" => "teacher",
        "student" => "student",
        _ => "user",
    }
    .to_string();
    let preset = match payload.preset.trim() {
        "learner" => "learner",
        _ => "standard",
    }
    .to_string();

    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let mut users = load_users_map(&paths);
        if users.contains_key(&username) {
            return Err((
                StatusCode::CONFLICT,
                format!("Username '{username}' already exists."),
            ));
        }
        let hash = bcrypt::hash(&payload.password, bcrypt::DEFAULT_COST)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let uid = format!("u_{}", &Uuid::new_v4().simple().to_string()[..12]);
        users.insert(
            username.clone(),
            json!({
                "id": uid,
                "hash": hash,
                "role": role,
                "preset": preset,
                "avatar": "",
                "disabled": false,
                "must_change_password": true,
                "created_at": now_utc_iso(),
            }),
        );
        save_users_map(&paths, &users).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({
            "ok": true,
            "user_id": uid,
            "username": username,
            "role": role,
            "is_admin": false,
            "preset": preset,
            "must_change_password": true,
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

fn delete_user_internal(
    paths: &RuntimePaths,
    users: &mut Map<String, Value>,
    username: &str,
    actor: &CurrentUser,
) -> Result<(), (StatusCode, String)> {
    if username == actor.username {
        return Err((
            StatusCode::BAD_REQUEST,
            "You cannot delete your own account".to_string(),
        ));
    }
    let Some(removed) = users.remove(username) else {
        return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
    };
    if let Some(uid) = removed.get("id").and_then(Value::as_str)
        && is_valid_user_id(uid)
    {
        delete_avatar_files(paths, uid);
    }
    Ok(())
}

pub async fn auth_admin_delete_user_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    username: String,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let mut users = load_users_map(&paths);
        delete_user_internal(&paths, &mut users, &username, &user)?;
        save_users_map(&paths, &users).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "ok": true }))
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
pub struct BatchDeleteUsersPayload {
    pub usernames: Vec<String>,
}

pub async fn auth_admin_batch_delete_users_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: BatchDeleteUsersPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
        let mut users = load_users_map(&paths);
        let mut results = Vec::new();
        let mut deleted_count = 0usize;
        let mut failed_count = 0usize;
        for uname in payload.usernames {
            match delete_user_internal(&paths, &mut users, &uname, &user) {
                Ok(()) => {
                    deleted_count += 1;
                    results.push(json!({ "username": uname, "ok": true, "error": Value::Null }));
                }
                Err((_, detail)) => {
                    failed_count += 1;
                    results.push(json!({ "username": uname, "ok": false, "error": detail }));
                }
            }
        }
        if deleted_count > 0 {
            save_users_map(&paths, &users)?;
        }
        Ok(json!({
            "ok": failed_count == 0,
            "deleted_count": deleted_count,
            "failed_count": failed_count,
            "results": results,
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

#[derive(Debug, Deserialize)]
pub struct SetRolePayload {
    pub role: String,
}

pub async fn auth_admin_set_role_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    username: String,
    payload: SetRolePayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if username == user.username {
        return err_resp(StatusCode::BAD_REQUEST, "You cannot change your own role");
    }
    let role = payload.role.trim().to_string();
    if !matches!(role.as_str(), "admin" | "teacher" | "student" | "user") {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Invalid role.");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let mut users = load_users_map(&paths);
        let Some(rec) = users.get_mut(&username).and_then(Value::as_object_mut) else {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        };
        rec.insert("role".to_string(), Value::String(role.clone()));
        save_users_map(&paths, &users).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "ok": true, "username": username, "role": role }))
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
pub struct AdminResetPasswordPayload {
    pub new_password: String,
}

pub async fn auth_admin_reset_password_handler(
    paths: RuntimePaths,
    auth: AuthService,
    user: CurrentUser,
    username: String,
    payload: AdminResetPasswordPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if !auth.auth_enabled() || auth.pocketbase_enabled() {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Password changes are only available for local authenticated accounts.",
        );
    }
    if payload.new_password.len() < 4 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Password must be at least 4 characters.",
        );
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let mut users = load_users_map(&paths);
        let Some(rec) = users.get_mut(&username).and_then(Value::as_object_mut) else {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        };
        let hash = bcrypt::hash(&payload.new_password, bcrypt::DEFAULT_COST)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        rec.insert("hash".to_string(), Value::String(hash));
        rec.insert("must_change_password".to_string(), Value::Bool(true));
        save_users_map(&paths, &users).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "ok": true, "username": username }))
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

pub async fn auth_admin_get_learner_profile_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    username: String,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let users = load_users_map(&paths);
        let Some(rec) = users.get(&username) else {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        };
        if rec.get("role").and_then(Value::as_str) == Some("admin")
            || rec
                .get("preset")
                .and_then(Value::as_str)
                .unwrap_or("standard")
                != "learner"
        {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        }
        Ok(json!({
            "learner_profile": rec.get("learner_profile").cloned().unwrap_or(Value::Null),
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

pub async fn auth_admin_put_learner_profile_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    username: String,
    payload: Value,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let mut users = load_users_map(&paths);
        let Some(rec) = users.get_mut(&username).and_then(Value::as_object_mut) else {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        };
        if rec.get("role").and_then(Value::as_str) == Some("admin")
            || rec
                .get("preset")
                .and_then(Value::as_str)
                .unwrap_or("standard")
                != "learner"
        {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        }
        rec.insert("learner_profile".to_string(), payload.clone());
        save_users_map(&paths, &users).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "learner_profile": payload }))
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

// ── 3. Multi-User Grants, Guardianships & Admin Resources ────────────────

pub async fn multi_user_list_users_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || {
        let users = load_users_map(&paths);
        let mut list: Vec<Value> = users
            .iter()
            .map(|(uname, rec)| public_user_info(uname, rec))
            .collect();
        list.sort_by(|a, b| {
            a["username"]
                .as_str()
                .unwrap_or("")
                .cmp(b["username"].as_str().unwrap_or(""))
        });
        json!({ "users": list })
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

pub async fn multi_user_admin_resources_handler(
    paths: RuntimePaths,
    user: CurrentUser,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || {
        let cat_path = paths.settings_dir().join("model_catalog.json");
        let catalog = fs::read_to_string(&cat_path)
            .ok()
            .and_then(|r| serde_json::from_str::<Value>(&r).ok())
            .map(|v| redact_catalog_secrets(&v))
            .unwrap_or_else(|| json!({}));
        let llm_profiles = catalog
            .get("services")
            .and_then(|s| s.get("llm"))
            .and_then(|l| l.get("profiles"))
            .cloned()
            .unwrap_or_else(|| json!([]));

        let mut kbs = Vec::new();
        if let Ok(rd) = fs::read_dir(paths.knowledge_bases_dir_for_user(LOCAL_ADMIN_ID, true)) {
            for e in rd.flatten() {
                if e.path().is_dir() {
                    let name = e.file_name().to_string_lossy().into_owned();
                    if !name.starts_with('.') {
                        kbs.push(json!({ "id": name, "name": name }));
                    }
                }
            }
        }
        let mut skills = Vec::new();
        if let Ok(rd) = fs::read_dir(paths.skills_dir_for_user(LOCAL_ADMIN_ID, true)) {
            for e in rd.flatten() {
                if e.path().join("SKILL.md").is_file() {
                    let name = e.file_name().to_string_lossy().into_owned();
                    skills.push(json!({ "name": name }));
                }
            }
        }
        let mut partners = Vec::new();
        if let Ok(rd) = fs::read_dir(paths.partners_dir()) {
            for e in rd.flatten() {
                if e.path().is_dir() && e.path().join("config.yaml").is_file() {
                    let id = e.file_name().to_string_lossy().into_owned();
                    partners.push(json!({ "partner_id": id, "name": id }));
                }
            }
        }
        let tools: Vec<Value> = USER_TOGGLEABLE_TOOL_NAMES
            .iter()
            .map(|t| json!({ "name": t }))
            .collect();

        json!({
            "models": { "llm": llm_profiles },
            "knowledge_bases": kbs,
            "skills": skills,
            "partners": partners,
            "reading_materials": [],
            "reading_extensions": [],
            "tools": tools,
            "mcp_tools": [],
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

pub async fn multi_user_admin_books_handler(user: CurrentUser) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    Json(json!({ "books": [] })).into_response()
}

fn guardians_file(paths: &RuntimePaths) -> PathBuf {
    paths.auth_dir().join("guardians.json")
}

fn load_guardians(path: &Path) -> Vec<Value> {
    fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .and_then(|v| {
            v.as_array()
                .cloned()
                .or_else(|| v.get("relationships").and_then(Value::as_array).cloned())
        })
        .unwrap_or_default()
}

fn save_guardians(path: &Path, items: &[Value]) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let raw = serde_json::to_string_pretty(&json!({ "relationships": items }))
        .map_err(|e| e.to_string())?;
    fs::write(path, raw).map_err(|e| e.to_string())
}

#[derive(Debug, Default, Deserialize)]
pub struct ListGuardiansQuery {
    #[serde(default)]
    pub include_revoked: bool,
}

pub async fn multi_user_list_guardians_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: ListGuardiansQuery,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || {
        let items: Vec<Value> = load_guardians(&guardians_file(&paths))
            .into_iter()
            .filter(|r| query.include_revoked || r.get("revoked_at").is_none_or(Value::is_null))
            .collect();
        json!({ "relationships": items })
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
pub struct AuthorizeGuardianPayload {
    pub guardian_user_id: String,
    pub learner_user_id: String,
    #[serde(default)]
    pub permissions: Vec<String>,
}

pub async fn multi_user_create_guardian_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: AuthorizeGuardianPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if payload.guardian_user_id == payload.learner_user_id {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Guardian and learner must be different users.",
        );
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let users = load_users_map(&paths);
        if find_user_by_id(&users, &payload.guardian_user_id).is_none()
            || find_user_by_id(&users, &payload.learner_user_id).is_none()
        {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        }
        let gpath = guardians_file(&paths);
        let mut items = load_guardians(&gpath);
        let dup = items.iter().any(|r| {
            r.get("revoked_at").is_none_or(Value::is_null)
                && r.get("guardian_user_id").and_then(Value::as_str)
                    == Some(payload.guardian_user_id.as_str())
                && r.get("learner_user_id").and_then(Value::as_str)
                    == Some(payload.learner_user_id.as_str())
        });
        if dup {
            return Err((
                StatusCode::CONFLICT,
                "Guardian relationship is already authorized.".to_string(),
            ));
        }
        let rel = json!({
            "id": format!("gr_{}", &Uuid::new_v4().simple().to_string()[..12]),
            "guardian_user_id": payload.guardian_user_id,
            "learner_user_id": payload.learner_user_id,
            "permissions": payload.permissions,
            "created_at": now_utc_iso(),
            "revoked_at": Value::Null,
            "revoked_by": Value::Null,
        });
        items.push(rel.clone());
        save_guardians(&gpath, &items).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({
            "relationship": rel,
            "actor_username": user.username,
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

pub async fn multi_user_delete_guardian_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    relationship_id: String,
    admin_required: bool,
) -> Response {
    if admin_required && let Err(resp) = require_admin(&user) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let gpath = guardians_file(&paths);
        let mut items = load_guardians(&gpath);
        let mut found = None;
        for item in &mut items {
            if item.get("id").and_then(Value::as_str) == Some(relationship_id.as_str()) {
                if !admin_required
                    && item.get("guardian_user_id").and_then(Value::as_str)
                        != Some(user.id.as_str())
                {
                    return Err((
                        StatusCode::NOT_FOUND,
                        "Guardian relationship not found".to_string(),
                    ));
                }
                if let Some(obj) = item.as_object_mut() {
                    obj.insert("revoked_at".to_string(), Value::String(now_utc_iso()));
                    obj.insert("revoked_by".to_string(), Value::String(user.id.clone()));
                }
                found = Some(item.clone());
                break;
            }
        }
        let Some(rel) = found else {
            return Err((
                StatusCode::NOT_FOUND,
                "Guardian relationship not found".to_string(),
            ));
        };
        save_guardians(&gpath, &items).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "relationship": rel, "ok": true }))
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

pub async fn multi_user_my_guardianships_handler(
    paths: RuntimePaths,
    user: CurrentUser,
) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let items: Vec<Value> = load_guardians(&guardians_file(&paths))
            .into_iter()
            .filter(|r| {
                r.get("revoked_at").is_none_or(Value::is_null)
                    && r.get("guardian_user_id").and_then(Value::as_str) == Some(user.id.as_str())
            })
            .collect();
        json!({ "relationships": items })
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

fn user_grant_file(paths: &RuntimePaths, user_id: &str) -> PathBuf {
    paths
        .auth_dir()
        .join("grants")
        .join(format!("{user_id}.json"))
}

fn default_user_grant(user_id: &str) -> Value {
    json!({
        "user_id": user_id,
        "models": { "llm": [] },
        "knowledge_bases": [],
        "skills": [],
        "partners": [],
        "enabled_tools": Value::Null,
        "mcp_tools": Value::Null,
        "exec_enabled": false,
        "learning_policy": Value::Null,
    })
}

pub async fn multi_user_get_grants_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    user_id: String,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if !is_valid_user_id(&user_id) {
        return err_resp(StatusCode::NOT_FOUND, "User not found");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let users = load_users_map(&paths);
        if find_user_by_id(&users, &user_id).is_none() {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        }
        let gpath = user_grant_file(&paths, &user_id);
        let grant = fs::read_to_string(&gpath)
            .ok()
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| default_user_grant(&user_id));
        Ok(json!({ "grant": grant }))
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
pub struct PutGrantPayload {
    pub grant: Value,
}

pub async fn multi_user_put_grants_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    user_id: String,
    payload: PutGrantPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if !is_valid_user_id(&user_id) {
        return err_resp(StatusCode::NOT_FOUND, "User not found");
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let users = load_users_map(&paths);
        let Some((_, rec)) = find_user_by_id(&users, &user_id) else {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        };
        if !payload.grant.is_object() {
            return Err((
                StatusCode::BAD_REQUEST,
                "Grant must be an object.".to_string(),
            ));
        }
        if rec.get("preset").and_then(Value::as_str) == Some("learner")
            && payload
                .grant
                .get("learning_policy")
                .is_none_or(Value::is_null)
        {
            return Err((
                StatusCode::BAD_REQUEST,
                "Learner accounts must retain a learning policy.".to_string(),
            ));
        }
        let mut grant = payload.grant;
        if let Some(obj) = grant.as_object_mut() {
            obj.insert("user_id".to_string(), Value::String(user_id.clone()));
        }
        let gpath = user_grant_file(&paths, &user_id);
        if let Some(parent) = gpath.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        }
        let raw = serde_json::to_string_pretty(&grant)
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        fs::write(&gpath, raw).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(json!({ "grant": grant }))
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

pub async fn multi_user_get_book_permission_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    user_id: String,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let users = load_users_map(&paths);
        let Some((_, rec)) = find_user_by_id(&users, &user_id) else {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        };
        let perm = rec
            .get("book_permission")
            .cloned()
            .unwrap_or_else(|| json!({ "create": false, "default": "none", "books": {} }));
        Ok(json!({ "permission": perm }))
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
pub struct BookPermissionPayload {
    #[serde(default)]
    pub create: bool,
    #[serde(default = "default_book_perm")]
    pub default: String,
    #[serde(default)]
    pub books: BTreeMap<String, String>,
}

fn default_book_perm() -> String {
    "none".to_string()
}

pub async fn multi_user_put_book_permission_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    user_id: String,
    payload: BookPermissionPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || -> Result<Value, (StatusCode, String)> {
        let mut users = load_users_map(&paths);
        let Some(uname) = find_user_by_id(&users, &user_id).map(|(u, _)| u.to_string()) else {
            return Err((StatusCode::NOT_FOUND, "User not found".to_string()));
        };
        let perm = json!({
            "create": payload.create,
            "default": payload.default,
            "books": payload.books,
        });
        if let Some(rec) = users.get_mut(&uname).and_then(Value::as_object_mut) {
            rec.insert("book_permission".to_string(), perm.clone());
        }
        save_users_map(&paths, &users).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e))?;
        Ok(json!({ "permission": perm }))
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
