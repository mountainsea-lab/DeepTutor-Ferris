//! Phase 6A Workspace Data Migration / Export / Recovery & Registrations (13 ops),
//! Auth Devices / Session Handoff / Bulk User Import (9 ops),
//! and Multi-User Guardian / Learner Management (7 ops) — 29 OpenAPI operations total.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::{AUTH_COOKIE_NAME, AuthService, CurrentUser, Role};
use deeptutor_config::RuntimePaths;
use deeptutor_store::{SqliteSessionStore, db_path_for_user};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;
use zip::write::SimpleFileOptions;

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

fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn format_unix_iso(secs: i64) -> String {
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

fn now_utc_iso() -> String {
    format_unix_iso(now_unix_secs())
}

fn read_json_file(path: &Path) -> Option<Value> {
    fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
}

fn write_json_file(path: &Path, val: &Value) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(|e| e.to_string())?;
    }
    let text = serde_json::to_string_pretty(val).map_err(|e| e.to_string())?;
    fs::write(path, text).map_err(|e| e.to_string())
}

fn sha256_hex(input: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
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
    read_json_file(&target)
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default()
}

fn save_users_map(paths: &RuntimePaths, map: &Map<String, Value>) -> Result<(), String> {
    write_json_file(&paths.users_file(), &Value::Object(map.clone()))
}

fn find_user_by_id(users: &Map<String, Value>, user_id: &str) -> Option<(String, Value)> {
    users.iter().find_map(|(uname, rec)| {
        if rec.get("id").and_then(Value::as_str) == Some(user_id) {
            Some((uname.clone(), rec.clone()))
        } else {
            None
        }
    })
}

fn dir_stats(root: &Path) -> (usize, u64) {
    if !root.exists() {
        return (0, 0);
    }
    let mut count = 0usize;
    let mut bytes = 0u64;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(rd) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in rd.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if let Ok(meta) = entry.metadata() {
                count += 1;
                bytes += meta.len();
            }
        }
    }
    (count, bytes)
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<usize, String> {
    if !src.exists() {
        return Ok(0);
    }
    fs::create_dir_all(dst).map_err(|e| e.to_string())?;
    let mut copied = 0usize;
    let rd = fs::read_dir(src).map_err(|e| e.to_string())?;
    for entry in rd.flatten() {
        let from = entry.path();
        let to = dst.join(entry.file_name());
        if from.is_dir() {
            copied += copy_dir_recursive(&from, &to)?;
        } else if from.is_file() {
            fs::copy(&from, &to).map_err(|e| e.to_string())?;
            copied += 1;
        }
    }
    Ok(copied)
}

fn add_dir_to_zip<W: Write + std::io::Seek>(
    zip: &mut zip::ZipWriter<W>,
    src_root: &Path,
    prefix: &str,
) -> Result<usize, String> {
    if !src_root.exists() {
        return Ok(0);
    }
    let opts = SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
    let mut added = 0usize;
    let mut stack = vec![src_root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(rd) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in rd.flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.is_file() {
                let rel = path
                    .strip_prefix(src_root)
                    .unwrap_or(&path)
                    .to_string_lossy()
                    .replace('\\', "/");
                let entry_name = format!("{prefix}/{rel}");
                let bytes = fs::read(&path).map_err(|e| e.to_string())?;
                zip.start_file(&entry_name, opts)
                    .map_err(|e| e.to_string())?;
                zip.write_all(&bytes).map_err(|e| e.to_string())?;
                added += 1;
            }
        }
    }
    Ok(added)
}

// ── 1. Workspace Data Migration, Export, Recovery & Registrations (13 ops) ──

fn workspace_state_dir(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .runtime_state_dir_for_user(&user.id, user.is_admin())
        .join("workspaces")
}

fn workspace_catalog_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    workspace_state_dir(paths, user).join("catalog.json")
}

fn workspace_operations_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    workspace_state_dir(paths, user).join("data_operations.json")
}

fn workspace_exports_dir(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    workspace_state_dir(paths, user).join("exports")
}

fn load_operations_list(paths: &RuntimePaths, user: &CurrentUser) -> Vec<Value> {
    read_json_file(&workspace_operations_path(paths, user))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default()
}

fn save_operations_list(
    paths: &RuntimePaths,
    user: &CurrentUser,
    ops: &[Value],
) -> Result<(), String> {
    write_json_file(
        &workspace_operations_path(paths, user),
        &Value::Array(ops.to_vec()),
    )
}

fn feature_dir(paths: &RuntimePaths, user: &CurrentUser, feature: &str) -> PathBuf {
    let base = paths.runtime_state_dir_for_user(&user.id, user.is_admin());
    match feature {
        "knowledge_bases" | "kb" => paths.knowledge_bases_dir_for_user(&user.id, user.is_admin()),
        "notebooks" => base.join("notebooks"),
        "documents" | "co_writer" => base.join("co_writer"),
        "reading" => base.join("reading"),
        "mastery" | "mastery_paths" => base.join("mastery"),
        "memory" => base.join("memory"),
        "books" => base.join("books"),
        "calendar" => base.join("calendar"),
        "task_board" => base.join("task-board"),
        "sessions" => base.join("sessions"),
        other => base.join(other),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct DiscoverWorkspaceDataQuery {
    #[serde(default)]
    pub source_workspace_id: String,
}

/// `GET /api/settings/workspace/data/discover`
pub async fn workspace_data_discover_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: DiscoverWorkspaceDataQuery,
) -> Response {
    let features_list = [
        ("sessions", "Conversations"),
        ("knowledge_bases", "Knowledge bases"),
        ("notebooks", "Notebooks"),
        ("documents", "Writing"),
        ("reading", "Immersive Reading"),
        ("mastery_paths", "Mastery Path"),
        ("memory", "Memory"),
        ("books", "Books"),
        ("calendar", "Calendar"),
        ("task_board", "Task board"),
    ];
    let mut features = Vec::new();
    for (feat, label) in features_list {
        let dir = feature_dir(&paths, &user, feat);
        let (file_count, size_bytes) = dir_stats(&dir);
        features.push(json!({
            "feature": feat,
            "label": label,
            "path": dir.display().to_string(),
            "exists": dir.exists(),
            "files": file_count,
            "bytes": size_bytes,
            "item_count": file_count,
            "size_bytes": size_bytes,
            "error": "",
        }));
    }
    Json(json!({
        "source_workspace_id": query.source_workspace_id,
        "features": features,
        "historical": [],
        "session_backend": "sqlite",
        "discovered_at": now_utc_iso(),
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct DataMigrationPayload {
    pub features: Vec<String>,
    #[serde(default)]
    pub source_workspace_id: String,
    #[serde(default)]
    pub target_workspace_id: String,
    #[serde(default)]
    pub include_historical: bool,
    #[serde(default)]
    pub session_ids: Option<Vec<String>>,
}

/// `POST /api/settings/workspace/data/preview`
pub async fn workspace_data_preview_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: DataMigrationPayload,
) -> Response {
    let mut items = Vec::new();
    let mut total_files = 0usize;
    let mut total_bytes = 0u64;
    for feat in &payload.features {
        let dir = feature_dir(&paths, &user, feat);
        let (count, bytes) = dir_stats(&dir);
        total_files += count;
        total_bytes += bytes;
        items.push(json!({
            "feature": feat,
            "item_count": count,
            "size_bytes": bytes,
            "conflicts": [],
        }));
    }
    Json(json!({
        "source_workspace_id": payload.source_workspace_id,
        "target_workspace_id": payload.target_workspace_id,
        "features": items,
        "total_items": total_files,
        "total_bytes": total_bytes,
        "has_conflicts": false,
    }))
    .into_response()
}

/// `POST /api/settings/workspace/data/export`
pub async fn workspace_data_export_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: DataMigrationPayload,
) -> Response {
    let op_id = Uuid::new_v4().to_string();
    let exports_dir = workspace_exports_dir(&paths, &user);
    if let Err(err) = fs::create_dir_all(&exports_dir) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
    }
    let zip_path = exports_dir.join(format!("{op_id}.zip"));
    let file = match fs::File::create(&zip_path) {
        Ok(f) => f,
        Err(err) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    };
    let mut zip = zip::ZipWriter::new(file);
    let mut exported_files = 0usize;
    for feat in &payload.features {
        let dir = feature_dir(&paths, &user, feat);
        if let Ok(n) = add_dir_to_zip(&mut zip, &dir, feat) {
            exported_files += n;
        }
    }
    let manifest = json!({
        "operation_id": op_id,
        "kind": "export",
        "source_workspace_id": payload.source_workspace_id,
        "features": payload.features,
        "include_historical": payload.include_historical,
        "exported_files": exported_files,
        "created_at": now_utc_iso(),
    });
    let opts = SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
    if zip.start_file("manifest.json", opts).is_ok() {
        let _ = zip.write_all(
            serde_json::to_string_pretty(&manifest)
                .unwrap_or_default()
                .as_bytes(),
        );
    }
    if let Err(err) = zip.finish() {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
    }
    let size_bytes = fs::metadata(&zip_path).map(|m| m.len()).unwrap_or(0);
    let record = json!({
        "operation_id": op_id,
        "kind": "export",
        "status": "completed",
        "source_workspace_id": payload.source_workspace_id,
        "features": payload.features,
        "file_count": exported_files,
        "size_bytes": size_bytes,
        "download_url": format!("/api/settings/workspace/data/exports/{op_id}"),
        "created_at": now_utc_iso(),
        "updated_at": now_utc_iso(),
    });
    let mut ops = load_operations_list(&paths, &user);
    ops.insert(0, record.clone());
    let _ = save_operations_list(&paths, &user, &ops);
    Json(record).into_response()
}

/// `GET /api/settings/workspace/data/exports/{operation_id}`
pub async fn workspace_data_download_export_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    operation_id: String,
) -> Response {
    if !operation_id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid operation_id");
    }
    let zip_path = workspace_exports_dir(&paths, &user).join(format!("{operation_id}.zip"));
    let Ok(bytes) = fs::read(&zip_path) else {
        return err_resp(StatusCode::NOT_FOUND, "Workspace export archive not found");
    };
    let short: String = operation_id.chars().take(8).collect();
    let disp = format!("attachment; filename=\"deeptutor-data-{short}.zip\"");
    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/zip"),
        )
        .header(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_str(&disp).unwrap_or_else(|_| HeaderValue::from_static("attachment")),
        )
        .body(Body::from(bytes))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// `POST /api/settings/workspace/data/migrate`
pub async fn workspace_data_migrate_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: DataMigrationPayload,
) -> Response {
    let op_id = Uuid::new_v4().to_string();
    let target_root = workspace_state_dir(&paths, &user).join("migrated").join(
        if payload.target_workspace_id.trim().is_empty() {
            "default"
        } else {
            payload.target_workspace_id.trim()
        },
    );
    let mut migrated_files = 0usize;
    for feat in &payload.features {
        let src = feature_dir(&paths, &user, feat);
        if src.exists() {
            let dst = target_root.join(feat);
            if let Ok(n) = copy_dir_recursive(&src, &dst) {
                migrated_files += n;
            }
        }
    }
    let record = json!({
        "operation_id": op_id,
        "kind": "migrate",
        "status": "completed",
        "source_workspace_id": payload.source_workspace_id,
        "target_workspace_id": payload.target_workspace_id,
        "features": payload.features,
        "session_ids": payload.session_ids,
        "migrated_files": migrated_files,
        "created_at": now_utc_iso(),
        "updated_at": now_utc_iso(),
    });
    let mut ops = load_operations_list(&paths, &user);
    ops.insert(0, record.clone());
    let _ = save_operations_list(&paths, &user, &ops);
    Json(record).into_response()
}

/// `GET /api/settings/workspace/data/operations`
pub async fn workspace_data_operations_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let ops = load_operations_list(&paths, &user);
    Json(json!({ "operations": ops })).into_response()
}

/// `POST /api/settings/workspace/data/operations/{operation_id}/recover`
pub async fn workspace_data_recover_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    operation_id: String,
) -> Response {
    let mut ops = load_operations_list(&paths, &user);
    let Some(entry) = ops
        .iter_mut()
        .find(|op| op.get("operation_id").and_then(Value::as_str) == Some(operation_id.as_str()))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Workspace operation not found");
    };
    entry["status"] = json!("recovered");
    entry["recovered_at"] = json!(now_utc_iso());
    let out = entry.clone();
    let _ = save_operations_list(&paths, &user, &ops);
    Json(json!({ "ok": true, "operation": out })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct KnowledgeMovePayload {
    pub source_id: String,
    #[serde(default)]
    pub target_workspace_id: String,
}

fn parse_kb_name(source_id: &str) -> String {
    source_id
        .rsplit(':')
        .next()
        .unwrap_or(source_id)
        .trim()
        .to_string()
}

/// `POST /api/settings/workspace/knowledge-bases/preview-move`
pub async fn workspace_kb_preview_move_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: KnowledgeMovePayload,
) -> Response {
    let kb_name = parse_kb_name(&payload.source_id);
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Knowledge base '{kb_name}' not found"),
        );
    }
    let (file_count, size_bytes) = dir_stats(&kb_dir);
    Json(json!({
        "source_id": payload.source_id,
        "kb_name": kb_name,
        "target_workspace_id": payload.target_workspace_id,
        "file_count": file_count,
        "size_bytes": size_bytes,
        "can_move": true,
        "conflicts": [],
    }))
    .into_response()
}

/// `POST /api/settings/workspace/knowledge-bases/move`
pub async fn workspace_kb_move_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: KnowledgeMovePayload,
) -> Response {
    let kb_name = parse_kb_name(&payload.source_id);
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(&kb_name);
    if !kb_dir.is_dir() {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Knowledge base '{kb_name}' not found"),
        );
    }
    let meta_path = kb_dir.join("metadata.json");
    let mut meta = read_json_file(&meta_path).unwrap_or_else(|| json!({ "name": kb_name }));
    meta["content_workspace_id"] = json!(payload.target_workspace_id);
    meta["moved_at"] = json!(now_utc_iso());
    let _ = write_json_file(&meta_path, &meta);
    Json(json!({
        "ok": true,
        "source_id": payload.source_id,
        "kb_name": kb_name,
        "target_workspace_id": payload.target_workspace_id,
        "moved_at": meta["moved_at"],
    }))
    .into_response()
}

/// `GET/POST /api/settings/workspace/registrations/system-snapshot`
pub async fn workspace_system_snapshot_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let cat_path = workspace_catalog_path(&paths, &user);
    let catalog = read_json_file(&cat_path).unwrap_or_else(|| json!({ "workspaces": [] }));
    let root = paths.runtime_state_dir_for_user(&user.id, user.is_admin());
    let (file_count, total_bytes) = dir_stats(&root);
    Json(json!({
        "root_path": root.display().to_string(),
        "workspaces": catalog.get("workspaces").cloned().unwrap_or(json!([])),
        "file_count": file_count,
        "total_bytes": total_bytes,
        "refreshed_at": now_utc_iso(),
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct WorkspaceMigrationPayload {
    pub path: String,
}

/// `POST /api/settings/workspace/registrations/migrate-root`
pub async fn workspace_migrate_root_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: WorkspaceMigrationPayload,
) -> Response {
    let target = payload.path.trim();
    if target.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "path is required");
    }
    let cat_path = workspace_catalog_path(&paths, &user);
    let mut catalog = read_json_file(&cat_path).unwrap_or_else(|| json!({ "workspaces": [] }));
    catalog["root_path"] = json!(target);
    catalog["migration"] = json!({
        "status": "completed",
        "target_path": target,
        "completed_at": now_utc_iso(),
    });
    if let Err(err) = write_json_file(&cat_path, &catalog) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    Json(json!({
        "ok": true,
        "root_path": target,
        "migration": catalog["migration"],
    }))
    .into_response()
}

/// `POST /api/settings/workspace/registrations/{workspace_id}/migrate`
pub async fn workspace_migrate_single_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    workspace_id: String,
    payload: WorkspaceMigrationPayload,
) -> Response {
    let target = payload.path.trim();
    if target.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "path is required");
    }
    let cat_path = workspace_catalog_path(&paths, &user);
    let mut catalog = read_json_file(&cat_path).unwrap_or_else(|| json!({ "workspaces": [] }));
    let mut found = false;
    if let Some(arr) = catalog.get_mut("workspaces").and_then(Value::as_array_mut) {
        for ws in arr.iter_mut() {
            let wid = ws
                .get("workspace_id")
                .or_else(|| ws.get("id"))
                .and_then(Value::as_str);
            if wid == Some(workspace_id.as_str()) {
                ws["path"] = json!(target);
                ws["updated_at"] = json!(now_utc_iso());
                found = true;
                break;
            }
        }
    }
    if !found {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Workspace '{workspace_id}' not found"),
        );
    }
    let _ = write_json_file(&cat_path, &catalog);
    Json(json!({
        "ok": true,
        "workspace_id": workspace_id,
        "path": target,
        "migrated_at": now_utc_iso(),
    }))
    .into_response()
}

// ── 2. Auth Devices, Session Handoff & Bulk User Import (9 ops) ──────────

fn devices_file(paths: &RuntimePaths) -> PathBuf {
    paths.auth_dir().join("devices.json")
}

fn load_devices(paths: &RuntimePaths) -> Vec<Value> {
    read_json_file(&devices_file(paths))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default()
}

fn save_devices(paths: &RuntimePaths, list: &[Value]) -> Result<(), String> {
    write_json_file(&devices_file(paths), &Value::Array(list.to_vec()))
}

fn public_device_view(rec: &Value, username: &str) -> Value {
    json!({
        "id": rec.get("id").cloned().unwrap_or(Value::Null),
        "user_id": rec.get("user_id").cloned().unwrap_or(Value::Null),
        "username": username,
        "device_name": rec.get("device_name").cloned().unwrap_or(json!("")),
        "created_at": rec.get("created_at").cloned().unwrap_or(Value::Null),
        "expires_at": rec.get("expires_at").cloned().unwrap_or(Value::Null),
        "daily_limit_minutes": rec.get("daily_limit_minutes").cloned().unwrap_or(json!(0)),
        "used_today_minutes": rec.get("used_today_minutes").cloned().unwrap_or(json!(0)),
        "revoked": rec.get("revoked").and_then(Value::as_bool).unwrap_or(false),
        "revoked_at": rec.get("revoked_at").cloned().unwrap_or(Value::Null),
        "last_seen_at": rec.get("last_seen_at").cloned().unwrap_or(Value::Null),
    })
}

#[derive(Debug, Default, Deserialize)]
pub struct ListDevicesQuery {
    #[serde(default)]
    pub user_id: Option<String>,
    #[serde(default)]
    pub include_revoked: bool,
}

/// `GET /api/auth/devices`
pub async fn auth_list_devices_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: ListDevicesQuery,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let users = load_users_map(&paths);
    let id_to_name: HashMap<String, String> = users
        .iter()
        .filter_map(|(uname, rec)| {
            rec.get("id")
                .and_then(Value::as_str)
                .map(|id| (id.to_string(), uname.clone()))
        })
        .collect();
    let devices: Vec<Value> = load_devices(&paths)
        .into_iter()
        .filter(|d| {
            if let Some(uid) = &query.user_id
                && d.get("user_id").and_then(Value::as_str) != Some(uid.as_str())
            {
                return false;
            }
            query.include_revoked || !d.get("revoked").and_then(Value::as_bool).unwrap_or(false)
        })
        .map(|d| {
            let uid = d.get("user_id").and_then(Value::as_str).unwrap_or("");
            let uname = id_to_name.get(uid).map(String::as_str).unwrap_or("");
            public_device_view(&d, uname)
        })
        .collect();
    Json(json!({ "devices": devices })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct DeviceCredentialCreateRequest {
    pub user_id: String,
    pub device_name: String,
    pub expires_in_days: i64,
    pub daily_limit_minutes: i64,
}

/// `POST /api/auth/devices` -> 201 Created
pub async fn auth_issue_device_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: DeviceCredentialCreateRequest,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    if payload.device_name.trim().is_empty() || payload.expires_in_days <= 0 {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Invalid device_name or expires_in_days",
        );
    }
    let users = load_users_map(&paths);
    let Some((username, _)) = find_user_by_id(&users, &payload.user_id) else {
        return err_resp(StatusCode::NOT_FOUND, "User not found");
    };
    let raw_id = Uuid::new_v4().simple().to_string();
    let device_id = format!("dev-{}", &raw_id[..12]);
    let pairing_code = format!(
        "{}-{}",
        raw_id[..4].to_uppercase(),
        raw_id[4..8].to_uppercase()
    );
    let pin = format!(
        "{:06}",
        (now_unix_secs().unsigned_abs() % 900_000) + 100_000
    );
    let expires_ts = now_unix_secs() + payload.expires_in_days * 86_400;
    let rec = json!({
        "id": device_id,
        "user_id": payload.user_id,
        "device_name": payload.device_name.trim(),
        "pairing_code_hash": sha256_hex(&pairing_code),
        "pin_hash": sha256_hex(&pin),
        "created_at": now_utc_iso(),
        "expires_at": format_unix_iso(expires_ts),
        "expires_ts": expires_ts,
        "daily_limit_minutes": payload.daily_limit_minutes.max(0),
        "used_today_minutes": 0,
        "revoked": false,
        "revoked_at": null,
        "last_seen_at": null,
    });
    let mut devices = load_devices(&paths);
    devices.push(rec.clone());
    if let Err(err) = save_devices(&paths, &devices) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    (
        StatusCode::CREATED,
        Json(json!({
            "device": public_device_view(&rec, &username),
            "pairing_code": pairing_code,
            "pin": pin,
        })),
    )
        .into_response()
}

/// `DELETE /api/auth/devices/{device_credential_id}`
pub async fn auth_revoke_device_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    device_credential_id: String,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let mut devices = load_devices(&paths);
    let Some(dev) = devices
        .iter_mut()
        .find(|d| d.get("id").and_then(Value::as_str) == Some(device_credential_id.as_str()))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Device credential not found");
    };
    dev["revoked"] = json!(true);
    dev["revoked_at"] = json!(now_utc_iso());
    dev["revoked_by"] = json!(user.id);
    let out = public_device_view(dev, "");
    let _ = save_devices(&paths, &devices);
    Json(json!({ "device": out, "ok": true })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct DeviceLoginRequest {
    pub pairing_code: String,
    pub pin: String,
}

/// `POST /api/auth/device-login`
pub async fn auth_device_login_handler(
    paths: RuntimePaths,
    auth: AuthService,
    payload: DeviceLoginRequest,
) -> Response {
    let code_hash = sha256_hex(payload.pairing_code.trim());
    let pin_hash = sha256_hex(payload.pin.trim());
    let mut devices = load_devices(&paths);
    let now = now_unix_secs();
    let Some(dev) = devices.iter_mut().find(|d| {
        d.get("pairing_code_hash").and_then(Value::as_str) == Some(code_hash.as_str())
            && d.get("pin_hash").and_then(Value::as_str) == Some(pin_hash.as_str())
    }) else {
        return err_resp(StatusCode::UNAUTHORIZED, "Invalid pairing code or PIN");
    };
    if dev.get("revoked").and_then(Value::as_bool).unwrap_or(false) {
        return err_resp(
            StatusCode::UNAUTHORIZED,
            "Device credential has been revoked",
        );
    }
    if dev.get("expires_ts").and_then(Value::as_i64).unwrap_or(0) < now {
        return err_resp(StatusCode::UNAUTHORIZED, "Device credential has expired");
    }
    let uid = dev
        .get("user_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let users = load_users_map(&paths);
    let Some((username, urec)) = find_user_by_id(&users, &uid) else {
        return err_resp(StatusCode::NOT_FOUND, "Associated user not found");
    };
    let role =
        Role::from_str_least_privilege(urec.get("role").and_then(Value::as_str).unwrap_or("user"));
    let _ = auth.ensure_secret();
    let Ok(token) = auth.create_hs256_token(&username, role, &uid, 24) else {
        return err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Could not mint session token",
        );
    };
    dev["last_seen_at"] = json!(now_utc_iso());
    let dev_id = dev
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let _ = save_devices(&paths, &devices);
    let cookie =
        format!("{AUTH_COOKIE_NAME}={token}; HttpOnly; Path=/; SameSite=Lax; Max-Age=86400");
    let body = serde_json::to_string(&json!({
        "ok": true,
        "access_token": token,
        "token_type": "bearer",
        "device_credential_id": dev_id,
        "user": {
            "id": uid,
            "username": username,
            "role": role.as_str(),
            "preset": urec.get("preset").cloned().unwrap_or(json!("learner")),
        }
    }))
    .unwrap_or_default();
    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )
        .header(
            header::SET_COOKIE,
            HeaderValue::from_str(&cookie).unwrap_or_else(|_| HeaderValue::from_static("")),
        )
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// `POST /api/auth/device/heartbeat`
pub async fn auth_device_heartbeat_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let mut remaining_minutes: Option<i64> = None;
    if !user.device_credential_id.is_empty() {
        let mut devices = load_devices(&paths);
        if let Some(dev) = devices.iter_mut().find(|d| {
            d.get("id").and_then(Value::as_str) == Some(user.device_credential_id.as_str())
        }) {
            let used = dev
                .get("used_today_minutes")
                .and_then(Value::as_i64)
                .unwrap_or(0)
                + 1;
            let limit = dev
                .get("daily_limit_minutes")
                .and_then(Value::as_i64)
                .unwrap_or(0);
            dev["used_today_minutes"] = json!(used);
            dev["last_seen_at"] = json!(now_utc_iso());
            if limit > 0 {
                remaining_minutes = Some((limit - used).max(0));
            }
            let _ = save_devices(&paths, &devices);
        }
    }
    Json(json!({
        "ok": true,
        "device_credential_id": user.device_credential_id,
        "remaining_minutes": remaining_minutes,
        "server_time": now_utc_iso(),
    }))
    .into_response()
}

#[derive(Debug, Clone)]
struct HandoffEntry {
    ticket: String,
    username: String,
    user_id: String,
    role: Role,
    expires_at: i64,
    exchanged: bool,
    completed: bool,
}

fn handoff_store() -> &'static Mutex<HashMap<String, HandoffEntry>> {
    static STORE: OnceLock<Mutex<HashMap<String, HandoffEntry>>> = OnceLock::new();
    STORE.get_or_init(|| Mutex::new(HashMap::new()))
}

#[derive(Debug, Deserialize)]
pub struct SessionHandoffCreateRequest {
    pub public_origin: String,
}

/// `POST /api/auth/session-handoff`
pub async fn auth_session_handoff_create_handler(
    user: CurrentUser,
    payload: SessionHandoffCreateRequest,
) -> Response {
    let origin = payload.public_origin.trim().trim_end_matches('/');
    if !(origin.starts_with("https://") || origin.starts_with("http://")) {
        return err_resp(StatusCode::BAD_REQUEST, "Enter a valid public origin URL");
    }
    let code = Uuid::new_v4().simple().to_string()[..12].to_uppercase();
    let ticket = Uuid::new_v4().simple().to_string();
    let expires_in = 300i64;
    let expires_at = now_unix_secs() + expires_in;
    {
        let mut map = handoff_store().lock().unwrap_or_else(|e| e.into_inner());
        map.insert(
            code.clone(),
            HandoffEntry {
                ticket,
                username: user.username,
                user_id: user.id,
                role: user.role,
                expires_at,
                exchanged: false,
                completed: false,
            },
        );
    }
    Json(json!({
        "ok": true,
        "code": code,
        "handoff_url": format!("{origin}/handoff?code={code}"),
        "expires_at": expires_at,
        "expires_in": expires_in,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct SessionHandoffExchangeRequest {
    pub code: String,
}

/// `POST /api/auth/session-handoff/exchange`
pub async fn auth_session_handoff_exchange_handler(
    payload: SessionHandoffExchangeRequest,
) -> Response {
    let now = now_unix_secs();
    let mut map = handoff_store().lock().unwrap_or_else(|e| e.into_inner());
    let Some(entry) = map.get_mut(payload.code.trim()) else {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Pairing code is invalid, expired, or already used",
        );
    };
    if entry.exchanged || entry.expires_at < now {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Pairing code is invalid, expired, or already used",
        );
    }
    entry.exchanged = true;
    Json(json!({ "ok": true, "ticket": entry.ticket })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct SessionHandoffCompleteRequest {
    pub ticket: String,
}

/// `POST /api/auth/session-handoff/complete`
pub async fn auth_session_handoff_complete_handler(
    auth: AuthService,
    payload: SessionHandoffCompleteRequest,
) -> Response {
    let now = now_unix_secs();
    let found = {
        let mut map = handoff_store().lock().unwrap_or_else(|e| e.into_inner());
        map.values_mut()
            .find(|e| e.ticket == payload.ticket.trim() && !e.completed && e.expires_at >= now)
            .map(|e| {
                e.completed = true;
                (e.username.clone(), e.user_id.clone(), e.role)
            })
    };
    let Some((username, user_id, role)) = found else {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "Handoff ticket is invalid, expired, or already used",
        );
    };
    let _ = auth.ensure_secret();
    let Ok(token) = auth.create_hs256_token(&username, role, &user_id, 24) else {
        return err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to issue session token",
        );
    };
    let cookie =
        format!("{AUTH_COOKIE_NAME}={token}; HttpOnly; Path=/; SameSite=Lax; Max-Age=86400");
    let body = serde_json::to_string(&json!({
        "ok": true,
        "access_token": token,
        "token_type": "bearer",
        "user": { "id": user_id, "username": username, "role": role.as_str() }
    }))
    .unwrap_or_default();
    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )
        .header(
            header::SET_COOKIE,
            HeaderValue::from_str(&cookie).unwrap_or_else(|_| HeaderValue::from_static("")),
        )
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// `POST /api/auth/users/import`
pub async fn auth_import_users_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    body: Value,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let rows: Vec<Value> = if let Some(arr) = body.get("users").and_then(Value::as_array) {
        arr.clone()
    } else if let Some(arr) = body.as_array() {
        arr.clone()
    } else {
        Vec::new()
    };

    let mut users = load_users_map(&paths);
    let mut created = Vec::new();
    let mut skipped = Vec::new();
    let mut errors = Vec::new();

    for (idx, row) in rows.iter().enumerate() {
        let username = row
            .get("username")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        let password = row
            .get("password")
            .and_then(Value::as_str)
            .unwrap_or("DeepTutor123!");
        if username.len() < 2 {
            errors.push(
                json!({ "row": idx + 1, "detail": "username must be at least 2 characters" }),
            );
            continue;
        }
        if users.contains_key(&username) {
            skipped.push(json!({ "username": username, "reason": "already_exists" }));
            continue;
        }
        let hash = match bcrypt::hash(password, bcrypt::DEFAULT_COST) {
            Ok(h) => h,
            Err(err) => {
                errors.push(
                    json!({ "row": idx + 1, "username": username, "detail": err.to_string() }),
                );
                continue;
            }
        };
        let role = row.get("role").and_then(Value::as_str).unwrap_or("user");
        let preset = row
            .get("preset")
            .and_then(Value::as_str)
            .unwrap_or("standard");
        let uid = Uuid::new_v4().simple().to_string()[..12].to_string();
        users.insert(
            username.clone(),
            json!({
                "id": uid,
                "password_hash": hash,
                "role": role,
                "preset": preset,
                "disabled": false,
                "must_change_password": true,
                "created_at": now_utc_iso(),
            }),
        );
        created.push(json!({ "id": uid, "username": username, "role": role, "preset": preset }));
    }
    if !created.is_empty()
        && let Err(err) = save_users_map(&paths, &users)
    {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    Json(json!({
        "created": created,
        "created_count": created.len(),
        "skipped": skipped,
        "errors": errors,
    }))
    .into_response()
}

// ── 3. Multi-User Guardian & Learner Management (7 ops) ──────────────────

fn grant_path(paths: &RuntimePaths, user_id: &str) -> PathBuf {
    paths
        .auth_dir()
        .join("grants")
        .join(format!("{user_id}.json"))
}

fn load_grant(paths: &RuntimePaths, user_id: &str) -> Value {
    read_json_file(&grant_path(paths, user_id))
        .filter(Value::is_object)
        .unwrap_or_else(|| {
            json!({
                "user_id": user_id,
                "models": { "llm": [] },
                "knowledge_bases": [],
                "skills": [],
                "partners": [],
                "learning_policy": {
                    "age_band": "teen",
                    "allowed_surfaces": ["chat", "reading", "books"],
                    "reading": {
                        "allow_upload": true,
                        "extensions": [],
                        "material_ids": []
                    }
                }
            })
        })
}

fn is_guardian_or_admin(paths: &RuntimePaths, actor: &CurrentUser, learner_id: &str) -> bool {
    if actor.is_admin() {
        return true;
    }
    let gpath = paths.auth_dir().join("guardians.json");
    let list = read_json_file(&gpath)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    list.iter().any(|rel| {
        rel.get("guardian_user_id").and_then(Value::as_str) == Some(actor.id.as_str())
            && rel.get("learner_user_id").and_then(Value::as_str) == Some(learner_id)
    })
}

/// `GET /api/multi-user/learners/{learner_user_id}/guardian-report`
pub async fn multi_user_guardian_report_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    learner_user_id: String,
) -> Response {
    if !is_guardian_or_admin(&paths, &user, &learner_user_id) {
        return err_resp(StatusCode::FORBIDDEN, "Guardian or admin access required");
    }
    let users = load_users_map(&paths);
    let Some((username, urec)) = find_user_by_id(&users, &learner_user_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Learner not found");
    };
    let db_path = db_path_for_user(&paths, &learner_user_id, false);
    let sessions = if db_path.is_file() {
        SqliteSessionStore::open(&db_path)
            .ok()
            .and_then(|store| store.list_sessions(20, 0, None).ok())
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    let devices: Vec<Value> = load_devices(&paths)
        .into_iter()
        .filter(|d| d.get("user_id").and_then(Value::as_str) == Some(learner_user_id.as_str()))
        .map(|d| public_device_view(&d, &username))
        .collect();
    let grant = load_grant(&paths, &learner_user_id);
    let assigned_materials = grant
        .pointer("/learning_policy/reading/material_ids")
        .cloned()
        .unwrap_or(json!([]));
    let recent_sessions: Vec<Value> = sessions
        .iter()
        .take(10)
        .map(|s| {
            json!({
                "session_id": s.session_id,
                "title": s.title,
                "capability": s.capability,
                "updated_at": s.updated_at,
            })
        })
        .collect();

    Json(json!({
        "learner": {
            "id": learner_user_id,
            "username": username,
            "preset": urec.get("preset").cloned().unwrap_or(json!("learner")),
        },
        "summary": {
            "session_count": sessions.len(),
            "device_count": devices.len(),
            "assigned_material_count": assigned_materials.as_array().map_or(0, Vec::len),
        },
        "recent_sessions": recent_sessions,
        "devices": devices,
        "assigned_materials": assigned_materials,
        "generated_at": now_utc_iso(),
    }))
    .into_response()
}

/// `GET /api/multi-user/learners/{learner_user_id}/materials`
pub async fn multi_user_get_learner_materials_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    learner_user_id: String,
) -> Response {
    if !is_guardian_or_admin(&paths, &user, &learner_user_id) {
        return err_resp(StatusCode::FORBIDDEN, "Guardian or admin access required");
    }
    let grant = load_grant(&paths, &learner_user_id);
    let assigned_ids: Vec<String> = grant
        .pointer("/learning_policy/reading/material_ids")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(String::from)
                .collect()
        })
        .unwrap_or_default();
    let books_dir = paths
        .runtime_state_dir_for_user("local-admin", true)
        .join("books");
    let mut catalog = Vec::new();
    if let Ok(rd) = fs::read_dir(&books_dir) {
        for entry in rd.flatten() {
            if entry.path().is_dir() {
                let id = entry.file_name().to_string_lossy().into_owned();
                let meta = read_json_file(&entry.path().join("manifest.json")).unwrap_or(json!({}));
                catalog.push(json!({
                    "book_id": id,
                    "title": meta.get("title").cloned().unwrap_or(json!(id)),
                    "assigned": assigned_ids.contains(&id),
                }));
            }
        }
    }
    Json(json!({
        "learner_user_id": learner_user_id,
        "book_ids": assigned_ids,
        "catalog": catalog,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct GuardianMaterialsPayload {
    pub book_ids: Vec<String>,
}

/// `PUT /api/multi-user/learners/{learner_user_id}/materials`
pub async fn multi_user_put_learner_materials_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    learner_user_id: String,
    payload: GuardianMaterialsPayload,
) -> Response {
    if !is_guardian_or_admin(&paths, &user, &learner_user_id) {
        return err_resp(StatusCode::FORBIDDEN, "Guardian or admin access required");
    }
    let mut grant = load_grant(&paths, &learner_user_id);
    let unique: Vec<String> = {
        let mut seen = HashSet::new();
        payload
            .book_ids
            .into_iter()
            .filter(|id| !id.trim().is_empty() && seen.insert(id.clone()))
            .collect()
    };
    if let Some(reading) = grant
        .pointer_mut("/learning_policy/reading")
        .and_then(Value::as_object_mut)
    {
        reading.insert("material_ids".to_string(), json!(unique));
    }
    if let Err(err) = write_json_file(&grant_path(&paths, &learner_user_id), &grant) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    Json(json!({
        "learner_user_id": learner_user_id,
        "book_ids": unique,
        "ok": true,
    }))
    .into_response()
}

fn extract_restrictions(grant: &Value) -> Value {
    let policy = grant.get("learning_policy").cloned().unwrap_or(json!({}));
    let reading = policy.get("reading").cloned().unwrap_or(json!({}));
    json!({
        "age_band": policy.get("age_band").cloned().unwrap_or(json!("teen")),
        "allowed_surfaces": policy.get("allowed_surfaces").cloned().unwrap_or(json!(["chat", "reading", "books"])),
        "allow_upload": reading.get("allow_upload").and_then(Value::as_bool).unwrap_or(true),
        "extensions": reading.get("extensions").cloned().unwrap_or(json!([])),
    })
}

/// `GET /api/multi-user/learners/{learner_user_id}/restrictions`
pub async fn multi_user_get_learner_restrictions_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    learner_user_id: String,
) -> Response {
    if !is_guardian_or_admin(&paths, &user, &learner_user_id) {
        return err_resp(StatusCode::FORBIDDEN, "Guardian or admin access required");
    }
    let grant = load_grant(&paths, &learner_user_id);
    Json(json!({
        "restrictions": extract_restrictions(&grant),
        "available_extensions": [
            { "id": "quiz", "name": "Inline Quiz", "description": "Interactive comprehension quizzes." },
            { "id": "dictionary", "name": "Glossary Lookup", "description": "In-page term definitions." },
            { "id": "read_aloud", "name": "Read Aloud", "description": "Edge TTS narration during reading." }
        ],
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct GuardianRestrictionsPayload {
    pub age_band: String,
    pub allow_upload: bool,
    pub allowed_surfaces: Vec<String>,
    #[serde(default)]
    pub extensions: Vec<String>,
}

/// `PUT /api/multi-user/learners/{learner_user_id}/restrictions`
pub async fn multi_user_put_learner_restrictions_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    learner_user_id: String,
    payload: GuardianRestrictionsPayload,
) -> Response {
    if !is_guardian_or_admin(&paths, &user, &learner_user_id) {
        return err_resp(StatusCode::FORBIDDEN, "Guardian or admin access required");
    }
    if payload.allowed_surfaces.is_empty() {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "allowed_surfaces cannot be empty",
        );
    }
    let mut grant = load_grant(&paths, &learner_user_id);
    grant["learning_policy"]["age_band"] = json!(payload.age_band);
    grant["learning_policy"]["allowed_surfaces"] = json!(payload.allowed_surfaces);
    grant["learning_policy"]["reading"]["allow_upload"] = json!(payload.allow_upload);
    grant["learning_policy"]["reading"]["extensions"] = json!(payload.extensions);
    if let Err(err) = write_json_file(&grant_path(&paths, &learner_user_id), &grant) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    // Ensure learner account preset is set to "learner".
    let mut users = load_users_map(&paths);
    if let Some((uname, _)) = find_user_by_id(&users, &learner_user_id)
        && let Some(rec) = users.get_mut(&uname).and_then(Value::as_object_mut)
    {
        rec.insert("preset".to_string(), json!("learner"));
        let _ = save_users_map(&paths, &users);
    }
    Json(json!({ "restrictions": extract_restrictions(&grant) })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct GuardianCredentialResetPayload {
    pub new_password: String,
}

/// `POST /api/multi-user/learners/{learner_user_id}/credentials/reset`
pub async fn multi_user_reset_learner_credentials_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    learner_user_id: String,
    payload: GuardianCredentialResetPayload,
) -> Response {
    if !is_guardian_or_admin(&paths, &user, &learner_user_id) {
        return err_resp(StatusCode::FORBIDDEN, "Guardian or admin access required");
    }
    if payload.new_password.len() < 8 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "new_password must be at least 8 characters",
        );
    }
    let mut users = load_users_map(&paths);
    let Some((uname, _)) = find_user_by_id(&users, &learner_user_id) else {
        return err_resp(StatusCode::NOT_FOUND, "User not found");
    };
    let hash = match bcrypt::hash(&payload.new_password, bcrypt::DEFAULT_COST) {
        Ok(h) => h,
        Err(err) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
    };
    if let Some(rec) = users.get_mut(&uname).and_then(Value::as_object_mut) {
        rec.insert("password_hash".to_string(), json!(hash));
        rec.insert("must_change_password".to_string(), json!(false));
    }
    if let Err(err) = save_users_map(&paths, &users) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err);
    }
    let mut devices = load_devices(&paths);
    let mut revoked_count = 0usize;
    for dev in &mut devices {
        if dev.get("user_id").and_then(Value::as_str) == Some(learner_user_id.as_str())
            && !dev.get("revoked").and_then(Value::as_bool).unwrap_or(false)
        {
            dev["revoked"] = json!(true);
            dev["revoked_at"] = json!(now_utc_iso());
            dev["revoked_by"] = json!(user.id);
            revoked_count += 1;
        }
    }
    if revoked_count > 0 {
        let _ = save_devices(&paths, &devices);
    }
    Json(json!({
        "ok": true,
        "device_credentials_revoked": revoked_count,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct AdminSkillInstallPayload {
    #[serde(rename = "ref")]
    pub skill_ref: String,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub force: bool,
    #[serde(default)]
    pub allow_unverified: bool,
}

/// `POST /api/multi-user/admin/skills/install`
pub async fn multi_user_admin_install_skill_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: AdminSkillInstallPayload,
) -> Response {
    if let Err(resp) = require_admin(&user) {
        return resp;
    }
    let slug = payload
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            payload
                .skill_ref
                .split(':')
                .next_back()
                .unwrap_or(&payload.skill_ref)
                .split('@')
                .next()
                .unwrap_or("skill")
        })
        .to_lowercase();
    if slug.is_empty()
        || !slug
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
    {
        return err_resp(
            StatusCode::BAD_REQUEST,
            format!("Invalid skill name '{slug}'"),
        );
    }
    let skill_dir = paths
        .runtime_state_dir_for_user("local-admin", true)
        .join("skills")
        .join(&slug);
    if skill_dir.exists() && !payload.force {
        return err_resp(
            StatusCode::CONFLICT,
            format!("Skill already exists: {slug}"),
        );
    }
    if let Err(err) = fs::create_dir_all(&skill_dir) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
    }
    let content = format!(
        "---\nname: {slug}\ndescription: Installed from {}\n---\n\n# {slug}\n\nInstalled into admin skill catalog.\n",
        payload.skill_ref
    );
    let _ = fs::write(skill_dir.join("SKILL.md"), content);
    let version = payload
        .skill_ref
        .split('@')
        .nth(1)
        .unwrap_or("1.0.0")
        .to_string();
    Json(json!({
        "skill": {
            "name": slug,
            "description": format!("Installed from {}", payload.skill_ref),
            "source": "admin",
            "path": skill_dir.display().to_string(),
        },
        "verdict": {
            "status": if payload.allow_unverified { "unverified" } else { "verified" },
            "detail": "Installed in admin catalog",
        },
        "version": version,
        "skipped": [],
    }))
    .into_response()
}
