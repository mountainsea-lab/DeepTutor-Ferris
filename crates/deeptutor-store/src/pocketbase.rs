//! Native Rust `M-15` PocketBase HTTP client & 60s-TTL token validator matching
//! `deeptutor/services/pocketbase_client.py` and `pocketbase_store.py`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use deeptutor_config::IntegrationsSettings;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use thiserror::Error;

const TOKEN_CACHE_TTL: Duration = Duration::from_secs(60);

#[derive(Debug, Error)]
pub enum PocketBaseError {
    #[error("PocketBase is not configured")]
    NotConfigured,
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("PocketBase API error ({status}): {detail}")]
    Api { status: u16, detail: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PocketBaseUser {
    pub id: String,
    pub username: String,
    pub email: String,
    pub role: String,
}

#[derive(Debug, Clone)]
pub struct PocketBaseClient {
    base_url: String,
    admin_email: String,
    admin_password: String,
    http: reqwest::Client,
    admin_token: Arc<Mutex<Option<String>>>,
    token_cache: Arc<Mutex<HashMap<String, (PocketBaseUser, Instant)>>>,
}

impl PocketBaseClient {
    pub fn new(
        base_url: impl Into<String>,
        admin_email: impl Into<String>,
        admin_password: impl Into<String>,
    ) -> Result<Self, PocketBaseError> {
        let trimmed = base_url.into().trim().trim_end_matches('/').to_string();
        if trimmed.is_empty() {
            return Err(PocketBaseError::NotConfigured);
        }
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(15))
            .build()?;
        Ok(Self {
            base_url: trimmed,
            admin_email: admin_email.into(),
            admin_password: admin_password.into(),
            http,
            admin_token: Arc::new(Mutex::new(None)),
            token_cache: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn from_integrations(cfg: &IntegrationsSettings) -> Result<Self, PocketBaseError> {
        Self::new(
            cfg.pocketbase_url.clone(),
            cfg.pocketbase_admin_email.clone(),
            cfg.pocketbase_admin_password.clone(),
        )
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub async fn ping(&self) -> Result<bool, PocketBaseError> {
        let resp = self
            .http
            .get(format!("{}/api/health", self.base_url))
            .send()
            .await?;
        Ok(resp.status().is_success())
    }

    pub async fn auth_admin(&self) -> Result<String, PocketBaseError> {
        let resp = self
            .http
            .post(format!("{}/api/admins/auth-with-password", self.base_url))
            .json(&json!({
                "identity": self.admin_email,
                "password": self.admin_password,
            }))
            .send()
            .await?;
        let status = resp.status();
        let val: Value = resp.json().await.unwrap_or(Value::Null);
        if !status.is_success() {
            return Err(PocketBaseError::Api {
                status: status.as_u16(),
                detail: val.to_string(),
            });
        }
        let tok = val
            .get("token")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if let Ok(mut guard) = self.admin_token.lock() {
            *guard = Some(tok.clone());
        }
        Ok(tok)
    }

    /// Validate a user JWT via `/api/collections/users/auth-refresh` with 60s TTL cache.
    pub async fn validate_user_token(
        &self,
        token: &str,
    ) -> Result<Option<PocketBaseUser>, PocketBaseError> {
        let now = Instant::now();
        if let Ok(cache) = self.token_cache.lock()
            && let Some((user, expires)) = cache.get(token)
            && *expires > now
        {
            return Ok(Some(user.clone()));
        }

        let resp = self
            .http
            .post(format!(
                "{}/api/collections/users/auth-refresh",
                self.base_url
            ))
            .bearer_auth(token)
            .send()
            .await?;
        if resp.status().as_u16() == 401 || resp.status().as_u16() == 403 {
            return Ok(None);
        }
        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let detail = resp.text().await.unwrap_or_default();
            return Err(PocketBaseError::Api { status, detail });
        }
        let val: Value = resp.json().await?;
        let rec = val.get("record").unwrap_or(&val);
        let user = PocketBaseUser {
            id: rec
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            username: rec
                .get("username")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            email: rec
                .get("email")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            role: rec
                .get("role")
                .and_then(Value::as_str)
                .unwrap_or("user")
                .to_string(),
        };
        if let Ok(mut cache) = self.token_cache.lock() {
            cache.insert(token.to_string(), (user.clone(), now + TOKEN_CACHE_TTL));
        }
        Ok(Some(user))
    }

    fn apply_admin_auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if let Ok(guard) = self.admin_token.lock()
            && let Some(ref tok) = *guard
            && !tok.is_empty()
        {
            return req.bearer_auth(tok);
        }
        req
    }

    pub async fn list_records(
        &self,
        collection: &str,
        page: usize,
        per_page: usize,
    ) -> Result<Value, PocketBaseError> {
        let url = format!(
            "{}/api/collections/{collection}/records?page={page}&perPage={per_page}",
            self.base_url
        );
        let resp = self.apply_admin_auth(self.http.get(&url)).send().await?;
        let status = resp.status();
        let val: Value = resp.json().await.unwrap_or(Value::Null);
        if !status.is_success() {
            return Err(PocketBaseError::Api {
                status: status.as_u16(),
                detail: val.to_string(),
            });
        }
        Ok(val)
    }

    pub async fn create_record(
        &self,
        collection: &str,
        body: &Value,
    ) -> Result<Value, PocketBaseError> {
        let url = format!("{}/api/collections/{collection}/records", self.base_url);
        let resp = self
            .apply_admin_auth(self.http.post(&url).json(body))
            .send()
            .await?;
        let status = resp.status();
        let val: Value = resp.json().await.unwrap_or(Value::Null);
        if !status.is_success() {
            return Err(PocketBaseError::Api {
                status: status.as_u16(),
                detail: val.to_string(),
            });
        }
        Ok(val)
    }

    pub async fn delete_record(
        &self,
        collection: &str,
        record_id: &str,
    ) -> Result<(), PocketBaseError> {
        let url = format!(
            "{}/api/collections/{collection}/records/{record_id}",
            self.base_url
        );
        let resp = self.apply_admin_auth(self.http.delete(&url)).send().await?;
        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let detail = resp.text().await.unwrap_or_default();
            return Err(PocketBaseError::Api { status, detail });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use axum::Router;
    use axum::http::StatusCode;
    use axum::routing::{delete, get, post};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn exercises_m15_pocketbase_health_auth_ttl_cache_and_records() {
        let refresh_calls = Arc::new(AtomicUsize::new(0));
        let rc = refresh_calls.clone();

        let app = Router::new()
            .route(
                "/api/health",
                get(|| async { axum::Json(json!({"code": 200})) }),
            )
            .route(
                "/api/admins/auth-with-password",
                post(|| async { axum::Json(json!({"token": "pb-admin-jwt"})) }),
            )
            .route(
                "/api/collections/users/auth-refresh",
                post(move || {
                    let c = rc.clone();
                    async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        axum::Json(json!({
                            "record": {
                                "id": "pb_u1",
                                "username": "alice",
                                "email": "alice@example.com",
                                "role": "admin"
                            }
                        }))
                    }
                }),
            )
            .route(
                "/api/collections/sessions/records",
                get(|| async { axum::Json(json!({"items": [{"id": "rec_1", "title": "Math"}]})) })
                    .post(|| async { axum::Json(json!({"id": "rec_2", "title": "Physics"})) }),
            )
            .route(
                "/api/collections/sessions/records/{id}",
                delete(|| async { StatusCode::NO_CONTENT }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let pb = PocketBaseClient::new(format!("http://{addr}"), "admin@dt.local", "pw").unwrap();
        assert!(pb.ping().await.unwrap());
        assert_eq!(pb.auth_admin().await.unwrap(), "pb-admin-jwt");

        // Validate twice -> 60s TTL cache guarantees only 1 network round-trip!
        let u1 = pb.validate_user_token("tok_alice").await.unwrap().unwrap();
        let u2 = pb.validate_user_token("tok_alice").await.unwrap().unwrap();
        assert_eq!(u1.username, "alice");
        assert_eq!(u2.role, "admin");
        assert_eq!(refresh_calls.load(Ordering::SeqCst), 1);

        let created = pb
            .create_record("sessions", &json!({"title": "Physics"}))
            .await
            .unwrap();
        assert_eq!(created["id"], "rec_2");
        let list = pb.list_records("sessions", 1, 20).await.unwrap();
        assert_eq!(list["items"].as_array().unwrap().len(), 1);
        pb.delete_record("sessions", "rec_2").await.unwrap();
    }
}
