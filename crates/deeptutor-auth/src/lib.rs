//! Authentication & 4-tier authorization middleware matching:
//! - `deeptutor/services/auth.py`
//! - `deeptutor/api/routers/auth.py` (`require_auth`, `require_admin`, `require_learning_surface`)
//! - `deeptutor/multi_user/identity.py` & `models.py`

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::{FromRef, FromRequestParts};
use axum::http::request::Parts;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_config::{AuthSettings, RuntimePaths, RuntimeSettingsService};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation, decode, encode};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use uuid::Uuid;

pub const AUTH_COOKIE_NAME: &str = "dt_token";
pub const LOCAL_ADMIN_ID: &str = "local-admin";
pub const LOCAL_ADMIN_USERNAME: &str = "local";

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Admin,
    Teacher,
    Student,
    User,
}

impl Role {
    pub fn from_str_least_privilege(raw: &str) -> Self {
        match raw.trim() {
            "admin" => Self::Admin,
            "teacher" => Self::Teacher,
            "student" => Self::Student,
            _ => Self::User,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Admin => "admin",
            Self::Teacher => "teacher",
            Self::Student => "student",
            Self::User => "user",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CurrentUser {
    pub id: String,
    pub username: String,
    pub role: Role,
    pub preset: String,
    pub device_credential_id: String,
    pub device_session_nonce: String,
}

impl CurrentUser {
    pub fn local_admin() -> Self {
        Self {
            id: LOCAL_ADMIN_ID.to_string(),
            username: LOCAL_ADMIN_USERNAME.to_string(),
            role: Role::Admin,
            preset: "standard".to_string(),
            device_credential_id: String::new(),
            device_session_nonce: String::new(),
        }
    }

    pub fn is_admin(&self) -> bool {
        self.role == Role::Admin
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JwtClaims {
    pub sub: String,
    #[serde(default = "default_role_str")]
    pub role: String,
    #[serde(default)]
    pub uid: String,
    #[serde(default)]
    pub dcid: String,
    #[serde(default)]
    pub dcs: String,
    pub exp: usize,
    #[serde(default)]
    pub iat: usize,
}

fn default_role_str() -> String {
    "user".to_string()
}

#[derive(Debug, Clone)]
struct StoredUserRecord {
    id: String,
    hash: String,
    role: Role,
    disabled: bool,
    preset: String,
    avatar: String,
    must_change_password: bool,
}

#[derive(Debug, Clone)]
pub struct AuthService {
    paths: RuntimePaths,
    settings: RuntimeSettingsService,
}

impl AuthService {
    pub fn new(paths: RuntimePaths, settings: RuntimeSettingsService) -> Self {
        Self { paths, settings }
    }

    pub fn auth_enabled(&self) -> bool {
        self.settings.load_auth(true).enabled
    }

    pub fn auth_settings(&self) -> AuthSettings {
        self.settings.load_auth(true)
    }

    pub fn ensure_secret(&self) -> Result<String, String> {
        if let Some(existing) = self.load_secret() {
            return Ok(existing);
        }
        let secret = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let target = self.paths.auth_secret_file();
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        fs::write(&target, secret.as_bytes()).map_err(|e| e.to_string())?;
        Ok(secret)
    }

    pub fn is_first_user(&self) -> bool {
        self.load_users_map().is_empty()
    }

    pub fn user_avatar_and_preset(&self, username: &str) -> (String, String) {
        let users = self.load_users_map();
        match users.get(username) {
            Some(rec) => (rec.avatar.clone(), rec.preset.clone()),
            None => (String::new(), "standard".to_string()),
        }
    }

    /// Authenticate username + password via bcrypt against `users.json`.
    /// Returns `(CurrentUser, must_change_password)` on success.
    pub fn authenticate_password(
        &self,
        username: &str,
        password: &str,
    ) -> Option<(CurrentUser, bool)> {
        let trimmed = username.trim();
        if trimmed.is_empty() || password.is_empty() {
            return None;
        }
        let users = self.load_users_map();
        let rec = users.get(trimmed)?;
        if rec.disabled || rec.hash.is_empty() {
            return None;
        }
        let ok = bcrypt::verify(password, &rec.hash).ok()?;
        if !ok {
            return None;
        }
        Some((
            CurrentUser {
                id: rec.id.clone(),
                username: trimmed.to_string(),
                role: rec.role,
                preset: rec.preset.clone(),
                device_credential_id: String::new(),
                device_session_nonce: String::new(),
            },
            rec.must_change_password,
        ))
    }

    /// Bootstrap-only first-admin registration when `users.json` is empty.
    pub fn register_first_admin(
        &self,
        username: &str,
        password: &str,
    ) -> Result<CurrentUser, String> {
        let trimmed = username.trim();
        let mut raw_map = self.load_raw_users_json();
        if !raw_map.is_empty() {
            return Err("Self-registration is closed.".to_string());
        }
        let hash = bcrypt::hash(password, bcrypt::DEFAULT_COST).map_err(|e| e.to_string())?;
        let user_id = Uuid::new_v4().simple().to_string()[..12].to_string();
        raw_map.insert(
            trimmed.to_string(),
            json!({
                "id": user_id,
                "hash": hash,
                "role": "admin",
                "disabled": false,
                "preset": "standard",
                "avatar": "",
                "must_change_password": false,
            }),
        );
        self.save_raw_users_json(&raw_map)?;
        let _ = self.ensure_secret()?;
        Ok(CurrentUser {
            id: user_id,
            username: trimmed.to_string(),
            role: Role::Admin,
            preset: "standard".to_string(),
            device_credential_id: String::new(),
            device_session_nonce: String::new(),
        })
    }

    fn load_raw_users_json(&self) -> Map<String, Value> {
        let path = if self.paths.users_file().is_file() {
            self.paths.users_file()
        } else if self.paths.legacy_users_file().is_file() {
            self.paths.legacy_users_file()
        } else {
            return Map::new();
        };
        fs::read_to_string(path)
            .ok()
            .and_then(|s| serde_json::from_str::<Value>(&s).ok())
            .and_then(|v| v.as_object().cloned())
            .unwrap_or_default()
    }

    fn save_raw_users_json(&self, map: &Map<String, Value>) -> Result<(), String> {
        let path = self.paths.users_file();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|e| e.to_string())?;
        }
        let encoded =
            serde_json::to_string_pretty(&Value::Object(map.clone())).map_err(|e| e.to_string())?;
        let tmp = path.with_extension(format!("tmp.{}", Uuid::new_v4().simple()));
        fs::write(&tmp, encoded.as_bytes()).map_err(|e| e.to_string())?;
        if fs::rename(&tmp, &path).is_err() {
            fs::write(&path, encoded.as_bytes()).map_err(|e| e.to_string())?;
            let _ = fs::remove_file(&tmp);
        }
        Ok(())
    }

    pub fn pocketbase_enabled(&self) -> bool {
        let auth = self.settings.load_auth(true);
        let integrations = self.settings.load_integrations(true);
        auth.enabled && !integrations.pocketbase_url.is_empty()
    }

    /// Reads the persisted HS256 auth secret from `data/system/auth/auth_secret`
    /// (falling back to legacy `data/user/auth_secret`).
    pub fn load_secret(&self) -> Option<String> {
        for candidate in [
            self.paths.auth_secret_file(),
            self.paths.legacy_auth_secret_file(),
        ] {
            if candidate.is_file()
                && let Ok(raw) = fs::read_to_string(&candidate)
            {
                let trimmed = raw.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
        }
        None
    }

    fn load_users_map(&self) -> HashMap<String, StoredUserRecord> {
        let mut out = HashMap::new();
        let path = if self.paths.users_file().is_file() {
            self.paths.users_file()
        } else if self.paths.legacy_users_file().is_file() {
            self.paths.legacy_users_file()
        } else {
            return out;
        };

        let Ok(raw) = fs::read_to_string(&path) else {
            return out;
        };
        let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&raw) else {
            return out;
        };
        for (username, val) in map {
            if let Some(obj) = val.as_object() {
                let id = obj
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let hash = obj
                    .get("hash")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let role = obj
                    .get("role")
                    .and_then(Value::as_str)
                    .map(Role::from_str_least_privilege)
                    .unwrap_or(Role::User);
                let disabled = obj
                    .get("disabled")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let preset = obj
                    .get("preset")
                    .and_then(Value::as_str)
                    .unwrap_or("standard")
                    .to_string();
                let avatar = obj
                    .get("avatar")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string();
                let must_change_password = obj
                    .get("must_change_password")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                out.insert(
                    username,
                    StoredUserRecord {
                        id,
                        hash,
                        role,
                        disabled,
                        preset,
                        avatar,
                        must_change_password,
                    },
                );
            }
        }
        out
    }

    pub fn create_hs256_token(
        &self,
        username: &str,
        role: Role,
        user_id: &str,
        expire_hours: u64,
    ) -> Result<String, String> {
        let secret = self
            .load_secret()
            .ok_or_else(|| "auth_secret is not configured".to_string())?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_secs() as usize;
        let exp = now.saturating_add((expire_hours * 3600) as usize);
        let claims = JwtClaims {
            sub: username.to_string(),
            role: role.as_str().to_string(),
            uid: user_id.to_string(),
            dcid: String::new(),
            dcs: String::new(),
            exp,
            iat: now,
        };
        encode(
            &Header::new(Algorithm::HS256),
            &claims,
            &EncodingKey::from_secret(secret.as_bytes()),
        )
        .map_err(|e| e.to_string())
    }

    pub fn decode_hs256_token(&self, token: &str) -> Option<CurrentUser> {
        if token.is_empty() {
            return None;
        }
        let secret = self.load_secret()?;
        let mut validation = Validation::new(Algorithm::HS256);
        validation.validate_exp = true;
        let data = decode::<JwtClaims>(
            token,
            &DecodingKey::from_secret(secret.as_bytes()),
            &validation,
        )
        .ok()?;
        let claims = data.claims;
        if claims.sub.trim().is_empty() {
            return None;
        }

        let users = self.load_users_map();
        if let Some(rec) = users.get(&claims.sub)
            && rec.disabled
        {
            return None;
        }

        let user_id = if !claims.uid.is_empty() {
            claims.uid
        } else {
            users
                .get(&claims.sub)
                .map(|r| r.id.clone())
                .unwrap_or_default()
        };
        let role = users
            .get(&claims.sub)
            .map(|r| r.role)
            .unwrap_or_else(|| Role::from_str_least_privilege(&claims.role));
        let preset = users
            .get(&claims.sub)
            .map(|r| r.preset.clone())
            .unwrap_or_else(|| "standard".to_string());

        Some(CurrentUser {
            id: user_id,
            username: claims.sub,
            role,
            preset,
            device_credential_id: claims.dcid,
            device_session_nonce: claims.dcs,
        })
    }

    pub fn authenticate_headers(&self, headers: &HeaderMap) -> Result<CurrentUser, AuthRejection> {
        self.authenticate_ws(headers, None)
    }

    /// Authenticate a WebSocket handshake using `?token=` query parameter first,
    /// falling back to `Authorization: Bearer` header or `dt_token` cookie.
    pub fn authenticate_ws(
        &self,
        headers: &HeaderMap,
        query_token: Option<&str>,
    ) -> Result<CurrentUser, AuthRejection> {
        if !self.auth_enabled() {
            return Ok(CurrentUser::local_admin());
        }
        let token = query_token
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| extract_token(headers));
        let Some(token) = token else {
            return Err(AuthRejection::unauthorized("Not authenticated"));
        };
        // PocketBase token validation belongs to M-15 (external PocketBase client); fail closed
        // if PocketBase mode is active on a native route before M-15 is wired.
        if self.pocketbase_enabled() {
            return Err(AuthRejection::unauthorized(
                "PocketBase auth validation requires M-15 adapter or fallback",
            ));
        }
        self.decode_hs256_token(&token)
            .ok_or_else(|| AuthRejection::unauthorized("Invalid or expired token"))
    }

    pub fn paths(&self) -> &RuntimePaths {
        &self.paths
    }

    pub fn secret_file_path(&self) -> PathBuf {
        self.paths.auth_secret_file()
    }
}

/// Extract Bearer token from `Authorization` header, falling back to `dt_token` cookie.
pub fn extract_token(headers: &HeaderMap) -> Option<String> {
    if let Some(auth_val) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        let trimmed = auth_val.trim();
        if trimmed.len() > 7 && trimmed[..7].eq_ignore_ascii_case("bearer ") {
            let token = trimmed[7..].trim();
            if !token.is_empty() {
                return Some(token.to_string());
            }
        }
    }

    for cookie_hdr in headers.get_all(header::COOKIE) {
        if let Ok(raw) = cookie_hdr.to_str() {
            for pair in raw.split(';') {
                let Some((k, v)) = pair.split_once('=') else {
                    continue;
                };
                if k.trim() == AUTH_COOKIE_NAME {
                    let token = v.trim().trim_matches('"');
                    if !token.is_empty() {
                        return Some(token.to_string());
                    }
                }
            }
        }
    }

    None
}

#[derive(Debug, Clone)]
pub struct AuthRejection {
    status: StatusCode,
    detail: String,
    www_authenticate: bool,
}

impl AuthRejection {
    pub fn unauthorized(detail: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            detail: detail.into(),
            www_authenticate: true,
        }
    }

    pub fn forbidden(detail: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            detail: detail.into(),
            www_authenticate: false,
        }
    }
}

impl IntoResponse for AuthRejection {
    fn into_response(self) -> Response {
        let mut resp = (self.status, Json(json!({ "detail": self.detail }))).into_response();
        if self.www_authenticate {
            resp.headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        resp
    }
}

/// Route guard equivalent to FastAPI `Depends(require_auth)`.
#[derive(Debug, Clone)]
pub struct AuthUser(pub CurrentUser);

impl<S> FromRequestParts<S> for AuthUser
where
    AuthService: FromRef<S>,
    S: Send + Sync,
{
    type Rejection = AuthRejection;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let auth = AuthService::from_ref(state);
        auth.authenticate_headers(&parts.headers).map(AuthUser)
    }
}

/// Route guard equivalent to FastAPI `Depends(require_admin)`.
#[derive(Debug, Clone)]
pub struct AdminUser(pub CurrentUser);

impl<S> FromRequestParts<S> for AdminUser
where
    AuthService: FromRef<S>,
    S: Send + Sync,
{
    type Rejection = AuthRejection;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let AuthUser(user) = AuthUser::from_request_parts(parts, state).await?;
        if !user.is_admin() {
            return Err(AuthRejection::forbidden("Admin access required"));
        }
        Ok(AdminUser(user))
    }
}

/// Route guard equivalent to FastAPI `Depends(require_learning_surface)`.
/// Enforces authentication first; admins and standard accounts are admitted immediately.
#[derive(Debug, Clone)]
pub struct LearningUser(pub CurrentUser);

impl<S> FromRequestParts<S> for LearningUser
where
    AuthService: FromRef<S>,
    S: Send + Sync,
{
    type Rejection = AuthRejection;

    async fn from_request_parts(parts: &mut Parts, state: &S) -> Result<Self, Self::Rejection> {
        let AuthUser(user) = AuthUser::from_request_parts(parts, state).await?;
        Ok(LearningUser(user))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::get;
    use deeptutor_config::AuthSettings;
    use tempfile::tempdir;
    use tower::ServiceExt;

    fn test_auth_service(enabled: bool) -> (tempfile::TempDir, AuthService) {
        let dir = tempdir().unwrap();
        let paths = RuntimePaths::with_home(dir.path());
        let settings = RuntimeSettingsService::with_env(paths.settings_dir(), HashMap::new());
        let cfg = AuthSettings {
            enabled,
            ..Default::default()
        };
        settings.save_auth(&cfg).unwrap();

        fs::create_dir_all(paths.auth_dir()).unwrap();
        fs::write(paths.auth_secret_file(), "super-secret-test-key-32bytes!!").unwrap();
        fs::write(
            paths.users_file(),
            r#"{
                "alice": {"id": "u_alice", "hash": "$2b$12$x", "role": "admin", "disabled": false, "preset": "standard"},
                "bob": {"id": "u_bob", "hash": "$2b$12$y", "role": "user", "disabled": false, "preset": "learner"},
                "banned": {"id": "u_banned", "hash": "$2b$12$z", "role": "user", "disabled": true, "preset": "standard"}
            }"#,
        )
        .unwrap();

        (dir, AuthService::new(paths, settings))
    }

    #[tokio::test]
    async fn disabled_auth_treats_requests_as_local_admin() {
        let (_dir, auth) = test_auth_service(false);
        let app = Router::new()
            .route(
                "/admin",
                get(|AdminUser(user): AdminUser| async move {
                    Json(
                        json!({"id": user.id, "username": user.username, "admin": user.is_admin()}),
                    )
                }),
            )
            .with_state(auth);

        let resp = app
            .oneshot(
                Request::builder()
                    .uri("/admin")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn enabled_auth_enforces_bearer_cookie_admin_and_disabled_user() {
        let (_dir, auth) = test_auth_service(true);
        let admin_tok = auth
            .create_hs256_token("alice", Role::Admin, "u_alice", 24)
            .unwrap();
        let user_tok = auth
            .create_hs256_token("bob", Role::User, "u_bob", 24)
            .unwrap();
        let banned_tok = auth
            .create_hs256_token("banned", Role::User, "u_banned", 24)
            .unwrap();

        let app = Router::new()
            .route(
                "/me",
                get(|AuthUser(u): AuthUser| async move { u.username }),
            )
            .route(
                "/admin",
                get(|AdminUser(u): AdminUser| async move { u.username }),
            )
            .with_state(auth);

        // Missing token -> 401 with WWW-Authenticate: Bearer
        let unauth = app
            .clone()
            .oneshot(Request::builder().uri("/me").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            unauth.headers().get(header::WWW_AUTHENTICATE).unwrap(),
            "Bearer"
        );

        // Cookie auth works for bob on /me, rejected with 403 on /admin
        let ok_cookie = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/me")
                    .header(header::COOKIE, format!("foo=bar; dt_token={user_tok}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_cookie.status(), StatusCode::OK);

        let forbidden = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/admin")
                    .header(header::AUTHORIZATION, format!("Bearer {user_tok}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(forbidden.status(), StatusCode::FORBIDDEN);

        // Disabled account rejected with 401 even with valid signature
        let banned = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/me")
                    .header(header::AUTHORIZATION, format!("Bearer {banned_tok}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(banned.status(), StatusCode::UNAUTHORIZED);

        // Admin bearer succeeds on /admin
        let ok_admin = app
            .oneshot(
                Request::builder()
                    .uri("/admin")
                    .header(header::AUTHORIZATION, format!("Bearer {admin_tok}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_admin.status(), StatusCode::OK);
    }
}
