//! Phase 1 native Rust route handlers:
//! - `GET /`
//! - `GET /health/live`
//! - `GET /health` & `GET /health/ready`
//! - `GET /api/modules`
//! - `GET /api/system/memory`
//! - `GET /api/system/update/job`

pub mod agent_wechat_bridge;
pub mod auth_routes;
pub mod book_routes;
pub mod business_tail_routes;
pub mod co_writer_routes;
pub mod cowriter_memory_adv_routes;
pub mod dashboard_calendar_routes;
pub mod files_routes;
pub mod imports;
pub mod kb_advanced_routes;
pub mod kb_github_sync;
pub mod kb_routes;
pub mod learning_journal_routes;
pub mod learning_reading_routes;
pub mod marginnote4_routes;
pub mod mastery_routes;
pub mod memory_probe;
pub mod memory_routes;
pub mod notebook_routes;
pub mod partner_routes;
pub mod partners_runtime_routes;
pub mod plugins_space_routes;
pub mod practice_routes;
pub mod question_notebook_routes;
pub mod reading_routes;
pub mod sessions;
pub mod settings_advanced_routes;
pub mod settings_routes;
pub mod subagent_routes;
pub mod users_routes;
pub mod video_tail_routes;
pub mod workbench_routes;
pub mod workspace_auth_multiuser_tail_routes;
pub mod workspace_system_routes;

use std::fs;
use std::sync::Arc;

use axum::extract::{FromRef, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::{AuthService, AuthUser, LearningUser};
use deeptutor_config::{ModuleCatalog, ModuleStatus, RuntimePaths, RuntimeSettingsService};
use serde::Serialize;
use serde_json::{Value, json};

#[derive(Clone)]
pub struct CoreRoutesState {
    pub paths: RuntimePaths,
    pub settings: RuntimeSettingsService,
    pub auth: AuthService,
    pub catalog: Option<Arc<ModuleCatalog>>,
}

impl CoreRoutesState {
    pub fn from_paths(paths: RuntimePaths) -> Self {
        let settings = RuntimeSettingsService::new(paths.settings_dir());
        let auth = AuthService::new(paths.clone(), settings.clone());
        let catalog = match ModuleCatalog::load(&paths) {
            Ok(cat) => Some(Arc::new(cat)),
            Err(err) => {
                tracing::warn!(error = %err, "Failed to load module manifests; /api/modules will return empty");
                None
            }
        };
        Self {
            paths,
            settings,
            auth,
            catalog,
        }
    }
}

impl FromRef<CoreRoutesState> for AuthService {
    fn from_ref(state: &CoreRoutesState) -> Self {
        state.auth.clone()
    }
}

/// `GET /` -> `{"message": "Welcome to DeepTutor API"}`
pub async fn root_handler() -> Json<Value> {
    Json(json!({ "message": "Welcome to DeepTutor API" }))
}

/// `GET /health/live` -> `{"status": "alive"}`
pub async fn health_live_handler() -> Json<Value> {
    Json(json!({ "status": "alive" }))
}

/// `GET /health` and `GET /health/ready` -> `{"status": "ready"}` (or 503 if not ready).
pub fn health_ready_response(ready: bool, reason: Option<&str>) -> Response {
    if ready {
        (StatusCode::OK, Json(json!({ "status": "ready" }))).into_response()
    } else if let Some(r) = reason {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "not_ready", "reason": r })),
        )
            .into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "not_ready" })),
        )
            .into_response()
    }
}

#[derive(Debug, Serialize)]
pub struct ModulesResponse {
    pub modules: Vec<ModuleStatus>,
}

/// `GET /api/modules` — protected by `require_auth` (exact schema match with `routers/modules.py`).
pub async fn list_modules_handler(
    _auth: AuthUser,
    State(state): State<CoreRoutesState>,
) -> Json<ModulesResponse> {
    let modules = match &state.catalog {
        Some(catalog) => catalog.module_statuses(&state.paths.modules_state_file(), false),
        None => Vec::new(),
    };
    Json(ModulesResponse { modules })
}

/// `GET /api/system/memory` — protected by `require_learning_surface`; returns `{"available": false}`
/// to non-admins and real process-tree RSS memory snapshot to admins (exact schema match with `routers/system.py`).
pub async fn system_memory_handler(LearningUser(user): LearningUser) -> Json<Value> {
    if !user.is_admin() {
        return Json(json!({ "available": false }));
    }
    let snapshot = tokio::task::spawn_blocking(memory_probe::capture)
        .await
        .ok();
    match snapshot {
        Some(snap) if !snap.processes.is_empty() => {
            Json(serde_json::to_value(snap).unwrap_or_else(|_| json!({ "available": false })))
        }
        _ => Json(json!({ "available": false })),
    }
}

/// `GET /api/system/update/job` — returns the persisted update job record or `null`.
pub async fn system_update_job_handler(
    _user: LearningUser,
    State(state): State<CoreRoutesState>,
) -> Json<Value> {
    let path = state.paths.update_job_file();
    if !path.is_file() {
        return Json(Value::Null);
    }
    let parsed = fs::read_to_string(&path)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
        .filter(Value::is_object);
    match parsed {
        Some(obj) => Json(json!({
            "id": obj.get("id").cloned().unwrap_or(Value::Null),
            "status": obj.get("status").cloned().unwrap_or(Value::Null),
            "current_version": obj.get("current_version").cloned().unwrap_or(Value::Null),
            "target_version": obj.get("target_version").cloned().unwrap_or(Value::Null),
            "created_at": obj.get("created_at").cloned().unwrap_or(Value::Null),
            "started_at": obj.get("started_at").cloned().unwrap_or(Value::Null),
            "finished_at": obj.get("finished_at").cloned().unwrap_or(Value::Null),
            "error": obj.get("error").cloned().unwrap_or(Value::Null),
            "restart_count": obj.get("restart_count").cloned().unwrap_or(json!(0)),
        })),
        None => Json(Value::Null),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::get;
    use tempfile::tempdir;
    use tower::ServiceExt;

    #[tokio::test]
    async fn core_routes_match_openapi_shapes() {
        let dir = tempdir().unwrap();
        let paths = RuntimePaths::with_home(dir.path());
        let state = CoreRoutesState::from_paths(paths);

        let app = Router::new()
            .route("/", get(root_handler))
            .route("/health/live", get(health_live_handler))
            .route("/api/modules", get(list_modules_handler))
            .route("/api/system/memory", get(system_memory_handler))
            .route("/api/system/update/job", get(system_update_job_handler))
            .with_state(state);

        // GET /api/modules
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/modules")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["modules"].as_array().unwrap().len(), 25);

        // GET /api/system/memory (local admin when auth disabled)
        let mem_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/system/memory")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(mem_resp.status(), StatusCode::OK);
        let mem_bytes = axum::body::to_bytes(mem_resp.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let mem: Value = serde_json::from_slice(&mem_bytes).unwrap();
        assert_eq!(mem["available"], true);
        assert!(mem["total_rss_bytes"].as_u64().unwrap() > 0);

        // GET /api/system/update/job -> null when no job file exists
        let job_resp = app
            .oneshot(
                Request::builder()
                    .uri("/api/system/update/job")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(job_resp.status(), StatusCode::OK);
        let job_bytes = axum::body::to_bytes(job_resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let job: Value = serde_json::from_slice(&job_bytes).unwrap();
        assert!(job.is_null());
    }
}
