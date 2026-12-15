//! Phase 2.3 native Notebook CRUD, statistics, record management & Markdown export
//! handlers matching `deeptutor/api/routers/notebook.py` and
//! `deeptutor/services/notebook/service.py`.
//!
//! Operates directly on `<user_workspace>/user/workspace/notebook/`:
//! - `notebooks_index.json`
//! - `<notebook_id>.json`
//!
//! Exact compatibility:
//! - Corrupted notebook files return HTTP `409 Conflict` with
//!   `{"detail": {"code": "notebook_unreadable", "notebook_id": ..., "message": ...}}`
//! - `PUT .../records/{record_id}` rejects edits to `output`/`user_query` with HTTP 400
//!   and supports partial field patches (never clobbering `kb_name` when omitted).

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use uuid::Uuid;

const RECORD_TYPES: &[&str] = &[
    "solve",
    "question",
    "research",
    "chat",
    "co_writer",
    "tutorbot",
    "reading",
    "video_learning",
];

fn now_unix_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn short_id() -> String {
    Uuid::new_v4().to_string()[..8].to_string()
}

fn atomic_write_json(path: &Path, val: &Value) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let encoded = serde_json::to_string_pretty(val)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    let tmp = path.with_extension(format!("tmp.{}", Uuid::new_v4().simple()));
    fs::write(&tmp, encoded.as_bytes())?;
    match fs::rename(&tmp, path) {
        Ok(()) => Ok(()),
        Err(_) => {
            fs::write(path, encoded.as_bytes())?;
            let _ = fs::remove_file(&tmp);
            Ok(())
        }
    }
}

struct CorruptedNotebook {
    notebook_id: String,
    message: String,
}

impl CorruptedNotebook {
    fn into_response(self) -> Response {
        (
            StatusCode::CONFLICT,
            Json(json!({
                "detail": {
                    "code": "notebook_unreadable",
                    "notebook_id": self.notebook_id,
                    "message": self.message,
                }
            })),
        )
            .into_response()
    }
}

fn safe_notebook_file(base_dir: &Path, notebook_id: &str) -> Result<PathBuf, Response> {
    let trimmed = notebook_id.trim();
    if trimmed.is_empty()
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed == "notebooks_index"
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": format!("Invalid notebook id: {notebook_id:?}") })),
        )
            .into_response());
    }
    Ok(base_dir.join(format!("{trimmed}.json")))
}

fn index_row(nb: &Value) -> Value {
    let count = nb
        .get("records")
        .and_then(Value::as_array)
        .map(Vec::len)
        .unwrap_or(0);
    json!({
        "id": nb.get("id").and_then(Value::as_str).unwrap_or(""),
        "name": nb.get("name").and_then(Value::as_str).unwrap_or(""),
        "description": nb.get("description").and_then(Value::as_str).unwrap_or(""),
        "created_at": nb.get("created_at").and_then(Value::as_f64).unwrap_or(0.0),
        "updated_at": nb.get("updated_at").and_then(Value::as_f64).unwrap_or(0.0),
        "record_count": count,
        "color": nb.get("color").and_then(Value::as_str).unwrap_or("#3B82F6"),
        "icon": nb.get("icon").and_then(Value::as_str).unwrap_or("book"),
    })
}

fn load_notebook_file(
    base_dir: &Path,
    notebook_id: &str,
) -> Result<Option<Value>, CorruptedNotebook> {
    let path = base_dir.join(format!("{notebook_id}.json"));
    if !path.is_file() {
        return Ok(None);
    }
    let raw = fs::read_to_string(&path).map_err(|e| CorruptedNotebook {
        notebook_id: notebook_id.to_string(),
        message: format!(
            "Notebook {notebook_id:?} is unreadable ({}): {e}",
            path.display()
        ),
    })?;
    let val: Value = serde_json::from_str(&raw).map_err(|e| CorruptedNotebook {
        notebook_id: notebook_id.to_string(),
        message: format!(
            "Notebook {notebook_id:?} is unreadable ({}): {e}",
            path.display()
        ),
    })?;
    let valid_id = val
        .get("id")
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty());
    let valid_records = val
        .get("records")
        .map(|r| r.as_array().is_some_and(|a| a.iter().all(Value::is_object)))
        .unwrap_or(true);
    if !val.is_object() || !valid_id || !valid_records {
        return Err(CorruptedNotebook {
            notebook_id: notebook_id.to_string(),
            message: format!("Notebook {notebook_id:?} has invalid JSON structure"),
        });
    }
    Ok(Some(val))
}

fn load_index_map(base_dir: &Path) -> HashMap<String, Value> {
    let idx_file = base_dir.join("notebooks_index.json");
    let mut map = HashMap::new();
    if let Ok(raw) = fs::read_to_string(&idx_file)
        && let Ok(val) = serde_json::from_str::<Value>(&raw)
        && let Some(arr) = val.get("notebooks").and_then(Value::as_array)
    {
        for row in arr {
            if let Some(id) = row.get("id").and_then(Value::as_str)
                && !id.is_empty()
            {
                map.insert(id.to_string(), row.clone());
            }
        }
    }
    map
}

fn save_index_map(base_dir: &Path, map: &HashMap<String, Value>) {
    let rows: Vec<Value> = map.values().cloned().collect();
    let _ = atomic_write_json(
        &base_dir.join("notebooks_index.json"),
        &json!({ "notebooks": rows }),
    );
}

fn touch_index_entry(base_dir: &Path, nb: &Value) {
    let Some(id) = nb.get("id").and_then(Value::as_str) else {
        return;
    };
    let mut map = load_index_map(base_dir);
    map.insert(id.to_string(), index_row(nb));
    save_index_map(base_dir, &map);
}

fn remove_index_entry(base_dir: &Path, notebook_id: &str) {
    let mut map = load_index_map(base_dir);
    if map.remove(notebook_id).is_some() {
        save_index_map(base_dir, &map);
    }
}

fn list_notebooks_sync(base_dir: &Path) -> Vec<Value> {
    let _ = fs::create_dir_all(base_dir);
    let mut rows = load_index_map(base_dir);
    let mut on_disk = HashSet::new();
    if let Ok(entries) = fs::read_dir(base_dir) {
        for e in entries.flatten() {
            let p = e.path();
            if p.extension().and_then(|s| s.to_str()) == Some("json")
                && let Some(stem) = p.file_stem().and_then(|s| s.to_str())
                && stem != "notebooks_index"
            {
                on_disk.insert(stem.to_string());
            }
        }
    }

    let mut changed = false;
    let stale: Vec<String> = rows
        .keys()
        .filter(|id| !on_disk.contains(*id))
        .cloned()
        .collect();
    for id in stale {
        rows.remove(&id);
        changed = true;
    }

    let mut damaged = Vec::new();
    let mut unknown: Vec<String> = on_disk
        .iter()
        .filter(|id| !rows.contains_key(*id))
        .cloned()
        .collect();
    unknown.sort();
    for id in unknown {
        match load_notebook_file(base_dir, &id) {
            Ok(Some(nb)) => {
                rows.insert(id, index_row(&nb));
                changed = true;
            }
            Ok(None) => {}
            Err(_) => {
                damaged.push(json!({ "id": id, "unreadable": true }));
            }
        }
    }
    if changed {
        save_index_map(base_dir, &rows);
    }

    let mut notebooks: Vec<Value> = rows.into_values().collect();
    notebooks.sort_by(|a, b| {
        let ua = a.get("updated_at").and_then(Value::as_f64).unwrap_or(0.0);
        let ub = b.get("updated_at").and_then(Value::as_f64).unwrap_or(0.0);
        ub.partial_cmp(&ua).unwrap_or(std::cmp::Ordering::Equal)
    });
    notebooks.extend(damaged);
    notebooks
}

// ── Route Handlers ──────────────────────────────────────────────────

pub async fn notebook_health_handler() -> Json<Value> {
    Json(json!({ "status": "healthy", "service": "notebook" }))
}

pub async fn list_notebooks_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let notebooks = list_notebooks_sync(&dir);
        let total = notebooks.len();
        json!({ "notebooks": notebooks, "total": total })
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

pub async fn notebook_statistics_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let notebooks = list_notebooks_sync(&dir);
        let mut total_records = 0usize;
        let mut type_counts: Map<String, Value> = RECORD_TYPES
            .iter()
            .map(|&t| (t.to_string(), json!(0)))
            .collect();

        for nb_info in &notebooks {
            let Some(id) = nb_info.get("id").and_then(Value::as_str) else {
                continue;
            };
            if let Ok(Some(nb)) = load_notebook_file(&dir, id)
                && let Some(records) = nb.get("records").and_then(Value::as_array)
            {
                for rec in records {
                    total_records += 1;
                    if let Some(rt) = rec.get("type").and_then(Value::as_str)
                        && let Some(v) = type_counts.get_mut(rt)
                    {
                        let cur = v.as_u64().unwrap_or(0);
                        *v = json!(cur + 1);
                    }
                }
            }
        }
        let recent: Vec<Value> = notebooks.iter().take(5).cloned().collect();
        json!({
            "total_notebooks": notebooks.len(),
            "total_records": total_records,
            "records_by_type": type_counts,
            "recent_notebooks": recent,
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

#[derive(Debug, Deserialize)]
pub struct CreateNotebookPayload {
    pub name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_color")]
    pub color: String,
    #[serde(default = "default_icon")]
    pub icon: String,
}

fn default_color() -> String {
    "#3B82F6".to_string()
}

fn default_icon() -> String {
    "book".to_string()
}

pub async fn create_notebook_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CreateNotebookPayload,
) -> Response {
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let _ = fs::create_dir_all(&dir);
        let id = short_id();
        let now = now_unix_secs();
        let nb = json!({
            "id": id,
            "name": payload.name,
            "description": payload.description,
            "created_at": now,
            "updated_at": now,
            "records": [],
            "color": payload.color,
            "icon": payload.icon,
        });
        atomic_write_json(&dir.join(format!("{id}.json")), &nb)?;
        touch_index_entry(&dir, &nb);
        Ok::<_, std::io::Error>(nb)
    })
    .await;

    match res {
        Ok(Ok(notebook)) => Json(json!({ "success": true, "notebook": notebook })).into_response(),
        Ok(Err(e)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("{e}") })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn get_notebook_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    notebook_id: String,
) -> Response {
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    if let Err(resp) = safe_notebook_file(&dir, &notebook_id) {
        return resp;
    }
    let res = tokio::task::spawn_blocking(move || load_notebook_file(&dir, &notebook_id)).await;
    match res {
        Ok(Ok(Some(nb))) => Json(nb).into_response(),
        Ok(Ok(None)) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "detail": "Notebook not found" })),
        )
            .into_response(),
        Ok(Err(corrupt)) => corrupt.into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct UpdateNotebookPayload {
    pub name: Option<String>,
    pub description: Option<String>,
    pub color: Option<String>,
    pub icon: Option<String>,
}

pub async fn update_notebook_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    notebook_id: String,
    payload: UpdateNotebookPayload,
) -> Response {
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    let file = match safe_notebook_file(&dir, &notebook_id) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let res = tokio::task::spawn_blocking(move || {
        let Some(mut nb) =
            load_notebook_file(&dir, &notebook_id).map_err(CorruptedNotebook::into_response)?
        else {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Notebook not found" })),
                )
                    .into_response(),
            );
        };
        if let Some(obj) = nb.as_object_mut() {
            if let Some(name) = payload.name {
                obj.insert("name".to_string(), json!(name));
            }
            if let Some(desc) = payload.description {
                obj.insert("description".to_string(), json!(desc));
            }
            if let Some(color) = payload.color {
                obj.insert("color".to_string(), json!(color));
            }
            if let Some(icon) = payload.icon {
                obj.insert("icon".to_string(), json!(icon));
            }
            obj.insert("updated_at".to_string(), json!(now_unix_secs()));
        }
        atomic_write_json(&file, &nb).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        touch_index_entry(&dir, &nb);
        Ok(Json(json!({ "success": true, "notebook": nb })).into_response())
    })
    .await;

    match res {
        Ok(Ok(r)) | Ok(Err(r)) => r,
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn delete_notebook_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    notebook_id: String,
) -> Response {
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    let file = match safe_notebook_file(&dir, &notebook_id) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let res = tokio::task::spawn_blocking(move || {
        if !file.is_file() {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Notebook not found" })),
                )
                    .into_response(),
            );
        }
        fs::remove_file(&file).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        remove_index_entry(&dir, &notebook_id);
        Ok(
            Json(json!({ "success": true, "message": "Notebook deleted successfully" }))
                .into_response(),
        )
    })
    .await;

    match res {
        Ok(Ok(r)) | Ok(Err(r)) => r,
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct AddRecordPayload {
    pub notebook_ids: Vec<String>,
    pub record_type: String,
    pub title: String,
    #[serde(default)]
    pub summary: String,
    pub user_query: String,
    pub output: String,
    #[serde(default)]
    pub metadata: Value,
    #[serde(default)]
    pub kb_name: Option<String>,
}

pub async fn add_record_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: AddRecordPayload,
) -> Response {
    if !RECORD_TYPES.contains(&payload.record_type.as_str()) {
        return (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "detail": format!("Invalid record_type: {}", payload.record_type) })),
        )
            .into_response();
    }
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    let res = tokio::task::spawn_blocking(move || {
        let rec_id = short_id();
        let now = now_unix_secs();
        let summary = payload.summary.trim().to_string();
        let meta = if payload.metadata.is_object() {
            payload.metadata
        } else {
            json!({})
        };
        let record = json!({
            "id": rec_id,
            "type": payload.record_type,
            "title": payload.title,
            "summary": summary,
            "user_query": payload.user_query,
            "output": payload.output,
            "metadata": meta,
            "created_at": now,
            "kb_name": payload.kb_name,
        });

        let mut added_to = Vec::new();
        for nb_id in &payload.notebook_ids {
            let Ok(file) = safe_notebook_file(&dir, nb_id) else {
                continue;
            };
            let Ok(Some(mut nb)) = load_notebook_file(&dir, nb_id) else {
                continue;
            };
            if let Some(obj) = nb.as_object_mut() {
                let records = obj
                    .entry("records")
                    .or_insert_with(|| Value::Array(Vec::new()));
                if let Some(arr) = records.as_array_mut() {
                    arr.push(record.clone());
                }
                obj.insert("updated_at".to_string(), json!(now));
            }
            if atomic_write_json(&file, &nb).is_ok() {
                touch_index_entry(&dir, &nb);
                added_to.push(nb_id.clone());
            }
        }

        json!({
            "success": true,
            "summary": summary,
            "record": record,
            "added_to_notebooks": added_to,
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

pub async fn remove_record_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    notebook_id: String,
    record_id: String,
) -> Response {
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    let file = match safe_notebook_file(&dir, &notebook_id) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let res = tokio::task::spawn_blocking(move || {
        let Some(mut nb) =
            load_notebook_file(&dir, &notebook_id).map_err(CorruptedNotebook::into_response)?
        else {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Record not found" })),
                )
                    .into_response(),
            );
        };
        let mut removed = false;
        if let Some(arr) = nb.get_mut("records").and_then(Value::as_array_mut) {
            let before = arr.len();
            arr.retain(|r| r.get("id").and_then(Value::as_str) != Some(record_id.as_str()));
            removed = arr.len() < before;
        }
        if !removed {
            return Ok((
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Record not found" })),
            )
                .into_response());
        }
        if let Some(obj) = nb.as_object_mut() {
            obj.insert("updated_at".to_string(), json!(now_unix_secs()));
        }
        atomic_write_json(&file, &nb).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        touch_index_entry(&dir, &nb);
        Ok(
            Json(json!({ "success": true, "message": "Record removed successfully" }))
                .into_response(),
        )
    })
    .await;

    match res {
        Ok(Ok(r)) | Ok(Err(r)) => r,
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct LocateRecordQuery {
    #[serde(default)]
    pub notebook_id: String,
}

pub async fn locate_record_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    record_id: String,
    query: LocateRecordQuery,
) -> Response {
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    let hint = query.notebook_id;
    let res = tokio::task::spawn_blocking(move || {
        let mut candidates = Vec::new();
        if !hint.trim().is_empty() {
            candidates.push(hint.trim().to_string());
        }
        for row in list_notebooks_sync(&dir) {
            if let Some(id) = row.get("id").and_then(Value::as_str)
                && !candidates.iter().any(|c| c == id)
            {
                candidates.push(id.to_string());
            }
        }
        for nb_id in candidates {
            if let Ok(Some(nb)) = load_notebook_file(&dir, &nb_id)
                && let Some(arr) = nb.get("records").and_then(Value::as_array)
                && arr
                    .iter()
                    .any(|r| r.get("id").and_then(Value::as_str) == Some(record_id.as_str()))
            {
                return Some(json!({ "notebook_id": nb_id, "record_id": record_id }));
            }
        }
        None
    })
    .await;

    match res {
        Ok(Some(found)) => Json(found).into_response(),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(json!({ "detail": "Favorite not found" })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn update_record_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    notebook_id: String,
    record_id: String,
    changes: Map<String, Value>,
) -> Response {
    if changes.contains_key("output") || changes.contains_key("user_query") {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "detail": "Favorites preserve their original content. Add this record to a note to edit it."
            })),
        )
            .into_response();
    }
    if changes.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "detail": "No fields to update" })),
        )
            .into_response();
    }
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    let file = match safe_notebook_file(&dir, &notebook_id) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let res = tokio::task::spawn_blocking(move || {
        let Some(mut nb) =
            load_notebook_file(&dir, &notebook_id).map_err(CorruptedNotebook::into_response)?
        else {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Record not found" })),
                )
                    .into_response(),
            );
        };
        let mut updated_record = None;
        if let Some(arr) = nb.get_mut("records").and_then(Value::as_array_mut) {
            for rec in arr.iter_mut() {
                if rec.get("id").and_then(Value::as_str) != Some(record_id.as_str()) {
                    continue;
                }
                if let Some(obj) = rec.as_object_mut() {
                    if let Some(title) = changes.get("title").and_then(Value::as_str) {
                        obj.insert("title".to_string(), json!(title));
                    }
                    if let Some(summary) = changes.get("summary").and_then(Value::as_str) {
                        obj.insert("summary".to_string(), json!(summary.trim()));
                    }
                    if let Some(new_meta) = changes.get("metadata").and_then(Value::as_object) {
                        let meta_entry = obj
                            .entry("metadata")
                            .or_insert_with(|| Value::Object(Map::new()));
                        if let Some(cur) = meta_entry.as_object_mut() {
                            for (k, v) in new_meta {
                                cur.insert(k.clone(), v.clone());
                            }
                        }
                    }
                    if let Some(kb_val) = changes.get("kb_name") {
                        obj.insert("kb_name".to_string(), kb_val.clone());
                    }
                }
                updated_record = Some(rec.clone());
                break;
            }
        }
        let Some(rec) = updated_record else {
            return Ok((
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Record not found" })),
            )
                .into_response());
        };
        if let Some(obj) = nb.as_object_mut() {
            obj.insert("updated_at".to_string(), json!(now_unix_secs()));
        }
        atomic_write_json(&file, &nb).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        touch_index_entry(&dir, &nb);
        Ok(Json(json!({ "success": true, "record": rec })).into_response())
    })
    .await;

    match res {
        Ok(Ok(r)) | Ok(Err(r)) => r,
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

#[derive(Debug, Deserialize)]
pub struct MoveRecordPayload {
    pub target_notebook_id: String,
}

pub async fn copy_record_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    notebook_id: String,
    record_id: String,
    payload: MoveRecordPayload,
) -> Response {
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    if let Err(resp) = safe_notebook_file(&dir, &notebook_id) {
        return resp;
    }
    let target_file = match safe_notebook_file(&dir, &payload.target_notebook_id) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let target_id = payload.target_notebook_id;
    let res = tokio::task::spawn_blocking(move || {
        let Some(src) =
            load_notebook_file(&dir, &notebook_id).map_err(CorruptedNotebook::into_response)?
        else {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Record or target notebook not found" })),
                )
                    .into_response(),
            );
        };
        let Some(mut tgt) =
            load_notebook_file(&dir, &target_id).map_err(CorruptedNotebook::into_response)?
        else {
            return Ok((
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Record or target notebook not found" })),
            )
                .into_response());
        };
        let Some(mut copied) = src
            .get("records")
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter()
                    .find(|r| r.get("id").and_then(Value::as_str) == Some(record_id.as_str()))
                    .cloned()
            })
        else {
            return Ok((
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Record or target notebook not found" })),
            )
                .into_response());
        };
        let now = now_unix_secs();
        if let Some(obj) = copied.as_object_mut() {
            obj.insert("id".to_string(), json!(short_id()));
            obj.insert("created_at".to_string(), json!(now));
        }
        if let Some(obj) = tgt.as_object_mut() {
            let recs = obj
                .entry("records")
                .or_insert_with(|| Value::Array(Vec::new()));
            if let Some(arr) = recs.as_array_mut() {
                arr.push(copied.clone());
            }
            obj.insert("updated_at".to_string(), json!(now));
        }
        atomic_write_json(&target_file, &tgt).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        touch_index_entry(&dir, &tgt);
        Ok(Json(json!({ "success": true, "record": copied })).into_response())
    })
    .await;

    match res {
        Ok(Ok(r)) | Ok(Err(r)) => r,
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn move_record_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    notebook_id: String,
    record_id: String,
    payload: MoveRecordPayload,
) -> Response {
    if notebook_id == payload.target_notebook_id {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "detail": "Record or target notebook not found" })),
        )
            .into_response();
    }
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    let src_file = match safe_notebook_file(&dir, &notebook_id) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let tgt_file = match safe_notebook_file(&dir, &payload.target_notebook_id) {
        Ok(p) => p,
        Err(resp) => return resp,
    };
    let target_id = payload.target_notebook_id;
    let res = tokio::task::spawn_blocking(move || {
        let Some(mut src) =
            load_notebook_file(&dir, &notebook_id).map_err(CorruptedNotebook::into_response)?
        else {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Record or target notebook not found" })),
                )
                    .into_response(),
            );
        };
        let Some(mut tgt) =
            load_notebook_file(&dir, &target_id).map_err(CorruptedNotebook::into_response)?
        else {
            return Ok((
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Record or target notebook not found" })),
            )
                .into_response());
        };
        let Some(record) = src
            .get("records")
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter()
                    .find(|r| r.get("id").and_then(Value::as_str) == Some(record_id.as_str()))
                    .cloned()
            })
        else {
            return Ok((
                StatusCode::NOT_FOUND,
                Json(json!({ "detail": "Record or target notebook not found" })),
            )
                .into_response());
        };

        let existing = tgt
            .get("records")
            .and_then(Value::as_array)
            .and_then(|arr| {
                arr.iter()
                    .find(|r| r.get("id").and_then(Value::as_str) == Some(record_id.as_str()))
                    .cloned()
            });
        if let Some(ref ex) = existing
            && ex != &record
        {
            return Ok((
                StatusCode::CONFLICT,
                Json(json!({
                    "detail": "The destination already contains a different version of this favorite."
                })),
            )
                .into_response());
        }

        let now = now_unix_secs();
        if existing.is_none()
            && let Some(obj) = tgt.as_object_mut()
        {
            let recs = obj
                .entry("records")
                .or_insert_with(|| Value::Array(Vec::new()));
            if let Some(arr) = recs.as_array_mut() {
                arr.push(record.clone());
            }
            obj.insert("updated_at".to_string(), json!(now));
        }
        // Write destination first so a crash never loses the sole copy.
        atomic_write_json(&tgt_file, &tgt).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        touch_index_entry(&dir, &tgt);

        if let Some(arr) = src.get_mut("records").and_then(Value::as_array_mut) {
            arr.retain(|r| r.get("id").and_then(Value::as_str) != Some(record_id.as_str()));
        }
        if let Some(obj) = src.as_object_mut() {
            obj.insert("updated_at".to_string(), json!(now));
        }
        atomic_write_json(&src_file, &src).map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "detail": format!("{e}") })),
            )
                .into_response()
        })?;
        touch_index_entry(&dir, &src);

        Ok(Json(json!({ "success": true, "record": record })).into_response())
    })
    .await;

    match res {
        Ok(Ok(r)) | Ok(Err(r)) => r,
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}

pub async fn export_notebook_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    notebook_id: String,
) -> Response {
    let dir = paths.notebook_dir_for_user(&user.id, user.is_admin());
    if let Err(resp) = safe_notebook_file(&dir, &notebook_id) {
        return resp;
    }
    let id_clone = notebook_id.clone();
    let res = tokio::task::spawn_blocking(move || {
        let Some(nb) =
            load_notebook_file(&dir, &id_clone).map_err(CorruptedNotebook::into_response)?
        else {
            return Ok::<_, Response>(
                (
                    StatusCode::NOT_FOUND,
                    Json(json!({ "detail": "Notebook not found" })),
                )
                    .into_response(),
            );
        };
        let name = nb.get("name").and_then(Value::as_str).unwrap_or(&id_clone);
        let mut lines = vec![format!("# {name}")];
        let desc = nb
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if !desc.is_empty() {
            lines.push(String::new());
            lines.push(format!("> {desc}"));
        }
        if let Some(records) = nb.get("records").and_then(Value::as_array) {
            for rec in records {
                lines.push(String::new());
                lines.push("---".to_string());
                lines.push(String::new());
                let title = rec
                    .get("title")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("(untitled)");
                lines.push(format!("## {title}"));

                let rtype = rec.get("type").and_then(Value::as_str).unwrap_or("");
                if !rtype.is_empty() {
                    lines.push(String::new());
                    lines.push(format!("*{rtype}*"));
                }
                let summary = rec
                    .get("summary")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if !summary.is_empty() {
                    lines.push(String::new());
                    lines.push(format!("> {summary}"));
                }
                let output = rec
                    .get("output")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if !output.is_empty() {
                    lines.push(String::new());
                    lines.push(output.to_string());
                }
            }
        }
        let mut md = lines.join("\n");
        md.push('\n');
        let mut resp = (StatusCode::OK, md).into_response();
        resp.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/markdown; charset=utf-8"),
        );
        if let Ok(cd) = HeaderValue::from_str(&format!("attachment; filename=\"{id_clone}.md\"")) {
            resp.headers_mut().insert(header::CONTENT_DISPOSITION, cd);
        }
        Ok(resp)
    })
    .await;

    match res {
        Ok(Ok(r)) | Ok(Err(r)) => r,
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "detail": format!("Join error: {e}") })),
        )
            .into_response(),
    }
}
