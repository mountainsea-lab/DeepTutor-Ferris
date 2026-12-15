//! Phase 3.5 native `/api/partners/*` handlers (`M-11`),
//! matching `deeptutor/api/routers/partners.py`.
//!
//! Routes handled natively (13 routes):
//! - `GET /api/partners/channels/schema`
//! - `GET /api/partners/souls`
//! - `POST /api/partners/souls` (admin)
//! - `GET /api/partners/souls/{soul_id}`
//! - `PUT /api/partners/souls/{soul_id}` (admin)
//! - `DELETE /api/partners/souls/{soul_id}` (admin)
//! - `GET /api/partners`
//! - `POST /api/partners`
//! - `GET /api/partners/{partner_id}`
//! - `PATCH /api/partners/{partner_id}`
//! - `DELETE /api/partners/{partner_id}`
//! - `GET /api/partners/{partner_id}/soul`
//! - `PUT /api/partners/{partner_id}/soul`

use std::collections::BTreeMap;

use axum::http::StatusCode;
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_partners::PartnerError;
use deeptutor_partners::channels::all_channel_schemas;
use deeptutor_partners::config::{
    DEFAULT_SOUL_MD, PartnerConfig, PartnerStore, restore_channel_secrets, slugify_partner_id,
    slugify_soul_id, strip_legacy_global_delivery,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn can_manage(cfg: &PartnerConfig, user: &CurrentUser) -> bool {
    user.is_admin() || (!cfg.owner_id.is_empty() && cfg.owner_id == user.id)
}

fn can_use(cfg: &PartnerConfig, user: &CurrentUser) -> bool {
    can_manage(cfg, user)
}

pub async fn partner_channels_schema_handler() -> Response {
    Json(json!({ "channels": all_channel_schemas() })).into_response()
}

// ── Souls library ────────────────────────────────────────────────────────

pub async fn list_souls_handler(paths: RuntimePaths) -> Response {
    let res = tokio::task::spawn_blocking(move || PartnerStore::new(&paths).list_souls()).await;
    match res {
        Ok(Ok(souls)) => Json(souls).into_response(),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct SoulCreatePayload {
    pub id: Option<String>,
    pub name: String,
    #[serde(default)]
    pub content: String,
}

pub async fn create_soul_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: SoulCreatePayload,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let name = payload.name.trim().to_string();
    if name.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "Soul name is required");
    }
    let raw_id = payload.id.as_deref().unwrap_or(&name);
    let soul_id = slugify_soul_id(raw_id);
    let content = payload.content;
    let res = tokio::task::spawn_blocking(move || {
        PartnerStore::new(&paths).create_soul(&soul_id, &name, &content)
    })
    .await;
    match res {
        Ok(Ok(entry)) => Json(entry).into_response(),
        Ok(Err(PartnerError::AlreadyExists(id))) => {
            err_resp(StatusCode::CONFLICT, format!("Soul '{id}' already exists"))
        }
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn get_soul_handler(paths: RuntimePaths, soul_id: String) -> Response {
    let res =
        tokio::task::spawn_blocking(move || PartnerStore::new(&paths).get_soul(&soul_id)).await;
    match res {
        Ok(Ok(Some(soul))) => Json(soul).into_response(),
        Ok(Ok(None)) => err_resp(StatusCode::NOT_FOUND, "Soul not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct SoulUpdatePayload {
    pub name: Option<String>,
    pub content: Option<String>,
}

pub async fn update_soul_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    soul_id: String,
    payload: SoulUpdatePayload,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let res = tokio::task::spawn_blocking(move || {
        PartnerStore::new(&paths).update_soul(
            &soul_id,
            payload.name.as_deref(),
            payload.content.as_deref(),
        )
    })
    .await;
    match res {
        Ok(Ok(Some(soul))) => Json(soul).into_response(),
        Ok(Ok(None)) => err_resp(StatusCode::NOT_FOUND, "Soul not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn delete_soul_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    soul_id: String,
) -> Response {
    if !user.is_admin() {
        return err_resp(StatusCode::FORBIDDEN, "Admin access required");
    }
    let id_ret = soul_id.clone();
    let res =
        tokio::task::spawn_blocking(move || PartnerStore::new(&paths).delete_soul(&soul_id)).await;
    match res {
        Ok(Ok(true)) => Json(json!({ "id": id_ret, "deleted": true })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Soul not found"),
        Ok(Err(e)) => err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

// ── Partner CRUD & SOUL.md ───────────────────────────────────────────────

pub async fn list_partners_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let res = tokio::task::spawn_blocking(move || {
        let store = PartnerStore::new(&paths);
        let mut out = Vec::new();
        for pid in store.list_partner_ids() {
            if let Ok(Some(cfg)) = store.load_config(&pid)
                && can_use(&cfg, &user)
            {
                out.push(cfg.to_list_item(&pid, can_manage(&cfg, &user)));
            }
        }
        out
    })
    .await;
    match res {
        Ok(items) => Json(items).into_response(),
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct SoulSpecPayload {
    #[serde(default = "default_soul_source")]
    pub source: String,
    pub id: Option<String>,
    pub content: Option<String>,
}

fn default_soul_source() -> String {
    "default".to_string()
}

#[derive(Debug, Deserialize)]
pub struct CreatePartnerPayload {
    #[serde(default)]
    pub workspace_id: String,
    pub partner_id: Option<String>,
    pub name: String,
    pub description: Option<String>,
    pub soul: Option<SoulSpecPayload>,
    pub channels: Option<Map<String, Value>>,
    pub llm_selection: Option<BTreeMap<String, String>>,
    pub backup_llm_selection: Option<BTreeMap<String, String>>,
    pub language: Option<String>,
    pub emoji: Option<String>,
    pub color: Option<String>,
    pub avatar: Option<String>,
    pub enabled_tools: Option<Vec<String>>,
    pub builtin_tools: Option<Vec<String>>,
    #[serde(default = "default_mcp_empty")]
    pub mcp_tools: Option<Vec<String>>,
    #[serde(default = "default_true")]
    pub start: bool,
}

fn default_mcp_empty() -> Option<Vec<String>> {
    Some(Vec::new())
}

fn default_true() -> bool {
    true
}

pub async fn create_partner_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CreatePartnerPayload,
) -> Response {
    let name = payload.name.trim().to_string();
    if name.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "Partner name is required");
    }
    let partner_id = slugify_partner_id(payload.partner_id.as_deref().unwrap_or(&name));
    let res = tokio::task::spawn_blocking(move || -> Result<Value, Response> {
        let store = PartnerStore::new(&paths);
        if store.partner_exists(&partner_id) {
            return Err(err_resp(
                StatusCode::CONFLICT,
                format!("Partner '{partner_id}' already exists"),
            ));
        }

        let mut soul_content = DEFAULT_SOUL_MD.to_string();
        let mut soul_origin = BTreeMap::new();
        if let Some(ref spec) = payload.soul {
            match spec.source.as_str() {
                "custom" => {
                    if let Some(ref c) = spec.content
                        && !c.trim().is_empty()
                    {
                        soul_content = c.clone();
                    }
                    soul_origin.insert("type".into(), "custom".into());
                }
                "library" => {
                    if let Some(ref sid) = spec.id
                        && let Ok(Some(tpl)) = store.get_soul(sid)
                    {
                        soul_content = tpl.content;
                        soul_origin.insert("type".into(), "library".into());
                        soul_origin.insert("id".into(), sid.clone());
                    }
                }
                _ => {
                    soul_origin.insert("type".into(), "default".into());
                }
            }
        }

        let cfg = PartnerConfig {
            name,
            description: payload.description.unwrap_or_default().trim().to_string(),
            owner_id: user.id.clone(),
            workspace_id: payload.workspace_id.trim().to_string(),
            channels: payload
                .channels
                .as_ref()
                .map(strip_legacy_global_delivery)
                .unwrap_or_default(),
            llm_selection: payload.llm_selection,
            backup_llm_selection: payload.backup_llm_selection,
            model: None,
            language: payload.language.unwrap_or_default().trim().to_string(),
            emoji: payload.emoji.unwrap_or_default().trim().to_string(),
            color: payload.color.unwrap_or_default().trim().to_string(),
            avatar: payload.avatar.unwrap_or_default(),
            soul_origin,
            enabled_tools: payload.enabled_tools,
            builtin_tools: payload.builtin_tools,
            mcp_tools: payload.mcp_tools,
            auto_start: payload.start,
        };
        store
            .save_config(&partner_id, &cfg)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        store
            .write_soul_md(&partner_id, &soul_content)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        let mut detail = cfg.to_detail_item(&partner_id, true);
        if let Some(obj) = detail.as_object_mut() {
            obj.insert(
                "provisioning".to_string(),
                json!({ "copied": {}, "errors": [] }),
            );
        }
        Ok(detail)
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

pub async fn get_partner_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    include_secrets: bool,
) -> Response {
    let res = tokio::task::spawn_blocking(move || -> Result<Value, Response> {
        let store = PartnerStore::new(&paths);
        let cfg = store
            .load_config(&partner_id)
            .map_err(|e| err_resp(StatusCode::BAD_REQUEST, e.to_string()))?
            .ok_or_else(|| err_resp(StatusCode::NOT_FOUND, "Partner not found"))?;
        if !can_use(&cfg, &user) {
            return Err(err_resp(StatusCode::NOT_FOUND, "Partner not found"));
        }
        let manageable = can_manage(&cfg, &user);
        let mut detail = cfg.to_detail_item(&partner_id, manageable);
        if include_secrets
            && manageable
            && let Some(obj) = detail.as_object_mut()
        {
            obj.insert("channels".to_string(), Value::Object(cfg.channels.clone()));
        }
        Ok(detail)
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

pub async fn patch_partner_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    patch: Map<String, Value>,
) -> Response {
    let res = tokio::task::spawn_blocking(move || -> Result<Value, Response> {
        let store = PartnerStore::new(&paths);
        let mut cfg = store
            .load_config(&partner_id)
            .map_err(|e| err_resp(StatusCode::BAD_REQUEST, e.to_string()))?
            .ok_or_else(|| err_resp(StatusCode::NOT_FOUND, "Partner not found"))?;
        if !can_manage(&cfg, &user) {
            return Err(err_resp(
                StatusCode::FORBIDDEN,
                "Partner management forbidden",
            ));
        }

        if let Some(v) = patch.get("name").and_then(Value::as_str) {
            cfg.name = v.to_string();
        }
        if let Some(v) = patch.get("description").and_then(Value::as_str) {
            cfg.description = v.to_string();
        }
        if let Some(v) = patch.get("workspace_id").and_then(Value::as_str) {
            cfg.workspace_id = v.to_string();
        }
        if let Some(v) = patch.get("language").and_then(Value::as_str) {
            cfg.language = v.to_string();
        }
        if let Some(v) = patch.get("emoji").and_then(Value::as_str) {
            cfg.emoji = v.to_string();
        }
        if let Some(v) = patch.get("color").and_then(Value::as_str) {
            cfg.color = v.to_string();
        }
        if let Some(v) = patch.get("avatar").and_then(Value::as_str) {
            cfg.avatar = v.to_string();
        }
        if let Some(ch_val) = patch.get("channels")
            && ch_val.is_object()
        {
            let restored = restore_channel_secrets(&Value::Object(cfg.channels.clone()), ch_val);
            if let Some(obj) = restored.as_object() {
                cfg.channels = strip_legacy_global_delivery(obj);
            }
        }
        if let Some(v) = patch.get("llm_selection") {
            cfg.llm_selection = if v.is_null() {
                None
            } else {
                serde_json::from_value(v.clone()).ok()
            };
            cfg.model = None;
        }
        if let Some(v) = patch.get("backup_llm_selection") {
            cfg.backup_llm_selection = if v.is_null() {
                None
            } else {
                serde_json::from_value(v.clone()).ok()
            };
        }
        if let Some(v) = patch.get("enabled_tools") {
            cfg.enabled_tools = if v.is_null() {
                None
            } else {
                serde_json::from_value(v.clone()).ok()
            };
        }
        if let Some(v) = patch.get("builtin_tools") {
            cfg.builtin_tools = if v.is_null() {
                None
            } else {
                serde_json::from_value(v.clone()).ok()
            };
        }
        if let Some(v) = patch.get("mcp_tools") {
            cfg.mcp_tools = if v.is_null() {
                None
            } else {
                serde_json::from_value(v.clone()).ok()
            };
        }

        store
            .save_config(&partner_id, &cfg)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        Ok(cfg.to_detail_item(&partner_id, true))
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

pub async fn delete_partner_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    let id_ret = partner_id.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<bool, Response> {
        let store = PartnerStore::new(&paths);
        let Some(cfg) = store
            .load_config(&partner_id)
            .map_err(|e| err_resp(StatusCode::BAD_REQUEST, e.to_string()))?
        else {
            return Ok(false);
        };
        if !can_manage(&cfg, &user) {
            return Err(err_resp(
                StatusCode::FORBIDDEN,
                "Partner management forbidden",
            ));
        }
        store
            .delete_partner(&partner_id)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
    })
    .await;

    match res {
        Ok(Ok(true)) => Json(json!({ "partner_id": id_ret, "destroyed": true })).into_response(),
        Ok(Ok(false)) => err_resp(StatusCode::NOT_FOUND, "Partner not found"),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

pub async fn get_partner_soul_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    let id_ret = partner_id.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<String, Response> {
        let store = PartnerStore::new(&paths);
        let cfg = store
            .load_config(&partner_id)
            .map_err(|e| err_resp(StatusCode::BAD_REQUEST, e.to_string()))?
            .ok_or_else(|| err_resp(StatusCode::NOT_FOUND, "Partner not found"))?;
        if !can_manage(&cfg, &user) {
            return Err(err_resp(
                StatusCode::FORBIDDEN,
                "Partner management forbidden",
            ));
        }
        store
            .read_soul_md(&partner_id)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
    })
    .await;

    match res {
        Ok(Ok(content)) => {
            Json(json!({ "partner_id": id_ret, "content": content })).into_response()
        }
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}

#[derive(Debug, Deserialize)]
pub struct PartnerSoulPutPayload {
    pub content: String,
}

pub async fn put_partner_soul_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    payload: PartnerSoulPutPayload,
) -> Response {
    let id_ret = partner_id.clone();
    let res = tokio::task::spawn_blocking(move || -> Result<(), Response> {
        let store = PartnerStore::new(&paths);
        let cfg = store
            .load_config(&partner_id)
            .map_err(|e| err_resp(StatusCode::BAD_REQUEST, e.to_string()))?
            .ok_or_else(|| err_resp(StatusCode::NOT_FOUND, "Partner not found"))?;
        if !can_manage(&cfg, &user) {
            return Err(err_resp(
                StatusCode::FORBIDDEN,
                "Partner management forbidden",
            ));
        }
        store
            .write_soul_md(&partner_id, &payload.content)
            .map_err(|e| err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
    })
    .await;

    match res {
        Ok(Ok(())) => Json(json!({ "partner_id": id_ret, "saved": true })).into_response(),
        Ok(Err(resp)) => resp,
        Err(e) => err_resp(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("Join error: {e}"),
        ),
    }
}
