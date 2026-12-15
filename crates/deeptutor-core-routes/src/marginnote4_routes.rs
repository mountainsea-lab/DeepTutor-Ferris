//! Phase 3.3 native `/api/marginnote4/*` HTTP bridge handlers (`M-08`),
//! matching `deeptutor/api/routers/marginnote4.py` 100%.
//!
//! Routes handled natively (6 routes):
//! - `POST   /api/marginnote4/pair`       (session auth)
//! - `GET    /api/marginnote4/devices`    (session auth)
//! - `DELETE /api/marginnote4/devices/{device_id}` (session auth)
//! - `GET    /api/marginnote4/status`     (session auth)
//! - `POST   /api/marginnote4/sync`       (device token: `Authorization: MarginNote <id>:<token>`)
//! - `POST   /api/marginnote4/heartbeat`  (device token: `Authorization: MarginNote <id>:<token>`)

use std::path::PathBuf;

use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_docs::marginnote4::{MarginNoteObject, MarginNoteStore, safe_kb_db_filename};
use serde::Deserialize;
use serde_json::{Value, json};

const MAX_SYNC_BATCH: usize = 2000;

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn requested_kb(headers: &HeaderMap) -> String {
    headers
        .get("x-mn4-kb")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("default")
        .to_string()
}

fn default_device_db_path(paths: &RuntimePaths, kb_name: &str) -> PathBuf {
    paths
        .marginnote4_dir_for_user("local-admin", true)
        .join(safe_kb_db_filename(kb_name))
}

fn user_db_path(paths: &RuntimePaths, user: &CurrentUser, kb_name: &str) -> PathBuf {
    paths
        .marginnote4_dir_for_user(&user.id, user.is_admin())
        .join(safe_kb_db_filename(kb_name))
}

fn authenticate_device(
    paths: &RuntimePaths,
    headers: &HeaderMap,
) -> Result<(String, MarginNoteStore), Response> {
    let auth = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let Some(raw) = auth.strip_prefix("MarginNote ") else {
        return Err(err_resp(
            StatusCode::UNAUTHORIZED,
            "Missing or malformed Authorization header.",
        ));
    };
    let Some((device_id, token)) = raw.split_once(':') else {
        return Err(err_resp(
            StatusCode::UNAUTHORIZED,
            "Invalid Authorization format.",
        ));
    };
    let kb_name = requested_kb(headers);
    let db_path = default_device_db_path(paths, &kb_name);
    let store = match MarginNoteStore::open_existing(&db_path) {
        Ok(Some(s)) => s,
        Ok(None) => {
            return Err(err_resp(
                StatusCode::FORBIDDEN,
                "Invalid device credentials.",
            ));
        }
        Err(e) => return Err(err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    };
    match store.verify_token(device_id, token) {
        Ok(true) => {
            let _ = store.touch_device(device_id);
            Ok((device_id.to_string(), store))
        }
        Ok(false) => Err(err_resp(
            StatusCode::FORBIDDEN,
            "Invalid device credentials.",
        )),
        Err(e) => Err(err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string())),
    }
}

#[derive(Debug, Deserialize)]
pub struct PairDevicePayload {
    #[serde(default)]
    pub device_name: String,
    #[serde(default = "default_device_kind")]
    pub device_kind: String,
}

fn default_device_kind() -> String {
    "macos".to_string()
}

pub async fn pair_device_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
    payload: PairDevicePayload,
) -> Response {
    if payload.device_name.chars().count() > 128 || payload.device_kind.chars().count() > 32 {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "Device metadata too long");
    }
    let kb_name = requested_kb(&headers);
    let u_path = user_db_path(&paths, &user, &kb_name);
    let d_path = default_device_db_path(&paths, &kb_name);
    if u_path != d_path {
        return err_resp(
            StatusCode::NOT_IMPLEMENTED,
            "MN4 device sync is not available for this account yet: pairing and sync would resolve different workspaces.",
        );
    }

    let name = payload.device_name;
    let kind = payload.device_kind;
    let res = tokio::task::spawn_blocking(move || {
        let store = MarginNoteStore::open(u_path)?;
        store.pair_device(&name, &kind)
    })
    .await;

    match res {
        Ok(Ok((device, token))) => Json(json!({
            "device_id": device.device_id,
            "token": token,
            "device_name": device.device_name,
            "device_kind": device.device_kind,
        }))
        .into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn list_devices_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
) -> Response {
    let kb_name = requested_kb(&headers);
    let db_path = user_db_path(&paths, &user, &kb_name);
    let res = tokio::task::spawn_blocking(move || {
        let store = MarginNoteStore::open(db_path)?;
        store.list_devices()
    })
    .await;
    match res {
        Ok(Ok(devices)) => Json(devices).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn revoke_device_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
    device_id: String,
) -> Response {
    let kb_name = requested_kb(&headers);
    let db_path = user_db_path(&paths, &user, &kb_name);
    let did = device_id.clone();
    let res = tokio::task::spawn_blocking(move || {
        let store = MarginNoteStore::open(db_path)?;
        store.revoke_device(&did)
    })
    .await;
    match res {
        Ok(Ok(true)) => {
            Json(json!({ "status": "revoked", "device_id": device_id })).into_response()
        }
        Ok(Ok(false)) => err_resp(
            StatusCode::NOT_FOUND,
            format!("Device {device_id} not found."),
        ),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn status_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    headers: HeaderMap,
) -> Response {
    let kb_name = requested_kb(&headers);
    let db_path = user_db_path(&paths, &user, &kb_name);
    let res = tokio::task::spawn_blocking(move || {
        let store = MarginNoteStore::open(db_path)?;
        let devices = store.list_devices()?.len();
        let objects = store.count(None)?;
        Ok::<_, deeptutor_docs::DocsError>((devices, objects))
    })
    .await;
    match res {
        Ok(Ok((devices, objects))) => Json(json!({
            "status": "ok",
            "devices": devices,
            "objects": objects,
        }))
        .into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct SyncObjectsPayload {
    #[serde(default)]
    pub cursor: String,
    #[serde(default)]
    pub objects: Vec<MarginNoteObject>,
    #[serde(default)]
    pub deleted_ids: Vec<String>,
}

pub async fn sync_objects_handler(
    paths: RuntimePaths,
    headers: HeaderMap,
    payload: SyncObjectsPayload,
) -> Response {
    if payload.cursor.chars().count() > 256
        || payload.objects.len() > MAX_SYNC_BATCH
        || payload.deleted_ids.len() > MAX_SYNC_BATCH
    {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Sync batch exceeds maximum allowed size",
        );
    }

    let res = tokio::task::spawn_blocking(move || -> Result<Value, Response> {
        let (device_id, store) = authenticate_device(&paths, &headers)?;
        let outcome = store
            .ingest(
                &device_id,
                &payload.cursor,
                &payload.objects,
                &payload.deleted_ids,
            )
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(json!({
            "stored": outcome.stored,
            "updated": outcome.updated,
            "deleted": outcome.deleted,
            "new_cursor": outcome.new_cursor,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn heartbeat_handler(paths: RuntimePaths, headers: HeaderMap) -> Response {
    let res = tokio::task::spawn_blocking(move || -> Result<Value, Response> {
        let (device_id, store) = authenticate_device(&paths, &headers)?;
        let count = store
            .count(Some(&device_id))
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(json!({
            "status": "ok",
            "device_id": device_id,
            "object_count": count,
        }))
    })
    .await;

    match res {
        Ok(Ok(val)) => Json(val).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}
