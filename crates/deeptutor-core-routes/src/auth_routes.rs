//! Phase 3.1 native `/api/auth` lifecycle handlers matching
//! `deeptutor/api/routers/auth.py` (standard JWT + bcrypt mode).
//!
//! Routes handled natively:
//! - `GET  /api/auth/status`
//! - `GET  /api/auth/is_first_user`
//! - `POST /api/auth/login`
//! - `POST /api/auth/register` (bootstrap first admin only)
//! - `POST /api/auth/logout`
//!
//! PocketBase mode, private-login-host handoff, and admin user-batch management
//! transparently fall back to Python.

use std::sync::OnceLock;

use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::{
    AUTH_COOKIE_NAME, AuthService, LOCAL_ADMIN_ID, LOCAL_ADMIN_USERNAME, extract_token,
};
use regex::Regex;
use serde::Deserialize;
use serde_json::json;

fn cookie_header_value(token: &str, max_age_secs: u64, secure: bool) -> String {
    let samesite = if secure { "None" } else { "Lax" };
    let sec_attr = if secure { "; Secure" } else { "" };
    format!(
        "{AUTH_COOKIE_NAME}={token}; HttpOnly; Path=/; Max-Age={max_age_secs}; SameSite={samesite}{sec_attr}"
    )
}

fn delete_cookie_header_value(secure: bool) -> String {
    let samesite = if secure { "None" } else { "Lax" };
    let sec_attr = if secure { "; Secure" } else { "" };
    format!(
        "{AUTH_COOKIE_NAME}=; HttpOnly; Path=/; Max-Age=0; Expires=Thu, 01 Jan 1970 00:00:00 GMT; SameSite={samesite}{sec_attr}"
    )
}

fn valid_username(raw: &str) -> bool {
    static EMAIL_RE: OnceLock<Regex> = OnceLock::new();
    static PLAIN_RE: OnceLock<Regex> = OnceLock::new();
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return false;
    }
    let email = EMAIL_RE
        .get_or_init(|| Regex::new(r"^[^@\s]+@[^@\s]+\.[^@\s]+$").expect("valid email regex"));
    let plain =
        PLAIN_RE.get_or_init(|| Regex::new(r"^[A-Za-z0-9_\-.]{3,64}$").expect("valid plain regex"));
    if email.is_match(trimmed) || plain.is_match(trimmed) {
        return true;
    }
    // CJK-only names allow 2..=64 characters (e.g. "张伟"), matching auth.py:235.
    let char_count = trimmed.chars().count();
    (2..=64).contains(&char_count)
        && trimmed
            .chars()
            .all(|c| ('\u{4e00}'..='\u{9fff}').contains(&c))
}

pub async fn auth_status_handler(auth: AuthService, headers: HeaderMap) -> Response {
    if !auth.auth_enabled() {
        return Json(json!({
            "enabled": false,
            "authenticated": true,
            "user_id": LOCAL_ADMIN_ID,
            "username": LOCAL_ADMIN_USERNAME,
            "role": "admin",
            "is_admin": true,
            "avatar": "",
            "preset": "standard",
            "learning_policy": null,
        }))
        .into_response();
    }

    let token = extract_token(&headers);
    let user = token.as_deref().and_then(|t| auth.decode_hs256_token(t));
    match user {
        Some(u) => {
            let (avatar, raw_preset) = auth.user_avatar_and_preset(&u.username);
            let preset = match raw_preset.as_str() {
                "learner" => "learner",
                "custom" => "custom",
                _ => "standard",
            };
            Json(json!({
                "enabled": true,
                "authenticated": true,
                "user_id": u.id,
                "username": u.username,
                "role": u.role.as_str(),
                "is_admin": u.is_admin(),
                "avatar": avatar,
                "preset": preset,
                "learning_policy": null,
            }))
            .into_response()
        }
        None => Json(json!({
            "enabled": true,
            "authenticated": false,
            "user_id": null,
            "username": null,
            "role": null,
            "is_admin": false,
            "avatar": "",
            "preset": null,
            "learning_policy": null,
        }))
        .into_response(),
    }
}

pub async fn is_first_user_handler(auth: AuthService) -> Response {
    let first = if auth.auth_enabled() {
        auth.is_first_user()
    } else {
        false
    };
    Json(json!({ "is_first_user": first })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct LoginPayload {
    pub username: String,
    pub password: String,
}

pub async fn login_handler(auth: AuthService, payload: LoginPayload) -> Response {
    let cfg = auth.auth_settings();
    if !cfg.enabled {
        return Json(json!({
            "ok": true,
            "message": "Auth is disabled — no login required.",
        }))
        .into_response();
    }

    let username = payload.username;
    let password = payload.password;
    let auth_bg = auth.clone();
    let result =
        tokio::task::spawn_blocking(move || auth_bg.authenticate_password(&username, &password))
            .await
            .ok()
            .flatten();

    let Some((user, must_change_password)) = result else {
        let mut resp = (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "detail": "Incorrect username or password" })),
        )
            .into_response();
        resp.headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        return resp;
    };

    let expire_hours = u64::from(cfg.token_expire_hours.max(1));
    if auth.ensure_secret().is_err() {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": "Failed to initialize auth secret" })),
        )
            .into_response();
    }
    let token = match auth.create_hs256_token(&user.username, user.role, &user.id, expire_hours) {
        Ok(t) => t,
        Err(err) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": err })),
            )
                .into_response();
        }
    };

    let mut resp = Json(json!({
        "ok": true,
        "user_id": user.id,
        "username": user.username,
        "role": user.role.as_str(),
        "is_admin": user.is_admin(),
        "must_change_password": must_change_password,
    }))
    .into_response();
    resp.headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    let cookie = cookie_header_value(&token, expire_hours * 3600, cfg.cookie_secure);
    if let Ok(val) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().append(header::SET_COOKIE, val);
    }
    resp
}

#[derive(Debug, Deserialize)]
pub struct RegisterPayload {
    pub username: String,
    pub password: String,
}

pub async fn register_handler(auth: AuthService, payload: RegisterPayload) -> Response {
    let cfg = auth.auth_settings();
    if !cfg.enabled {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "Auth is disabled — registration is not available." })),
        )
            .into_response();
    }

    let username = payload.username.trim().to_string();
    if !valid_username(&username) {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "detail": "Enter a valid email address or username" })),
        )
            .into_response();
    }
    if payload.password.chars().count() < 8 {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "detail": "Password must be at least 8 characters" })),
        )
            .into_response();
    }

    if !auth.is_first_user() {
        return (
            StatusCode::FORBIDDEN,
            Json(json!({
                "detail": "Self-registration is closed. Ask an administrator to create your account."
            })),
        )
            .into_response();
    }

    let password = payload.password;
    let auth_bg = auth.clone();
    let created =
        tokio::task::spawn_blocking(move || auth_bg.register_first_admin(&username, &password))
            .await;

    match created {
        Ok(Ok(user)) => {
            let mut resp = (
                StatusCode::CREATED,
                Json(json!({
                    "ok": true,
                    "user_id": user.id,
                    "username": user.username,
                    "role": user.role.as_str(),
                    "is_first_user": true,
                    "is_admin": user.is_admin(),
                })),
            )
                .into_response();
            resp.headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            resp
        }
        Ok(Err(msg)) => (StatusCode::FORBIDDEN, Json(json!({ "detail": msg }))).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn logout_handler(auth: AuthService) -> Response {
    let cfg = auth.auth_settings();
    let mut resp = Json(json!({ "ok": true })).into_response();
    let del = delete_cookie_header_value(cfg.cookie_secure);
    if let Ok(val) = HeaderValue::from_str(&del) {
        resp.headers_mut().append(header::SET_COOKIE, val);
    }
    resp
}
