//! Phase 5E Partners Runtime Supervisor, Chat/Sessions/Links/Tasks/Onboarding/QR,
//! and Partner Groups CRUD + Multi-Partner Discussion handlers:
//!
//! ## Partners Runtime (`deeptutor/api/routers/partners.py`, prefix `/api/partners`, 39 routes)
//! - `GET  /api/partners/soul-sources`
//! - `GET  /api/partners/navigation`
//! - `GET  /api/partners/consultation-session`
//! - `GET  /api/partners/recent`
//! - `GET  /api/partners/tool-options`
//! - `GET  /api/partners/commands/palette`
//! - `GET  /api/partners/drafts/{draft_id}`
//! - `POST /api/partners/drafts/{draft_id}/confirm`
//! - `POST /api/partners/{partner_id}/start`
//! - `POST /api/partners/{partner_id}/stop`
//! - `POST /api/partners/{partner_id}/channels/reload`
//! - `GET  /api/partners/{partner_id}/channels/status`
//! - `POST /api/partners/{partner_id}/channels/weixin/qr`
//! - `GET  /api/partners/{partner_id}/channels/weixin/qr/{session_id}`
//! - `POST /api/partners/{partner_id}/channel-onboarding/start`
//! - `GET  /api/partners/{partner_id}/channel-onboarding/{session_id}`
//! - `DELETE /api/partners/{partner_id}/channel-onboarding/{session_id}`
//! - `POST /api/partners/{partner_id}/channel-onboarding/{session_id}/apply`
//! - `GET  /api/partners/{partner_id}/workspaces`
//! - `GET  /api/partners/{partner_id}/assets`
//! - `POST /api/partners/{partner_id}/assets`
//! - `DELETE /api/partners/{partner_id}/assets/{asset_type}/{name}`
//! - `POST /api/partners/{partner_id}/links/code`
//! - `GET  /api/partners/{partner_id}/links`
//! - `DELETE /api/partners/{partner_id}/links/{*key}`
//! - `GET  /api/partners/{partner_id}/history`
//! - `GET  /api/partners/{partner_id}/history/page`
//! - `GET  /api/partners/{partner_id}/scheduled-tasks/{job_id}`
//! - `PUT  /api/partners/{partner_id}/scheduled-tasks/{job_id}`
//! - `POST /api/partners/{partner_id}/scheduled-tasks`
//! - `GET  /api/partners/{partner_id}/web-continuity`
//! - `PUT  /api/partners/{partner_id}/web-continuity`
//! - `GET  /api/partners/{partner_id}/sessions`
//! - `POST /api/partners/{partner_id}/sessions/archive`
//! - `POST /api/partners/{partner_id}/sessions/resume`
//! - `POST /api/partners/{partner_id}/sessions/delete`
//! - `POST /api/partners/{partner_id}/sessions/branch`
//! - `POST /api/partners/{partner_id}/chat`
//! - `POST /api/partners/{partner_id}/chat/execute-stream` (SSE)
//!
//! ## Partner Groups (`deeptutor/api/routers/partner_groups.py`, prefix `/api/partner-groups`, 21 routes)
//! - `GET/POST /api/partner-groups`
//! - `GET /api/partner-groups/discussion-modes`
//! - `GET /api/partner-groups/shared-memory-types`
//! - `GET/PATCH/DELETE /api/partner-groups/{group_id}`
//! - `GET /api/partner-groups/{group_id}/history`
//! - `GET/POST /api/partner-groups/{group_id}/sessions`
//! - `DELETE /api/partner-groups/{group_id}/sessions/{session_key}`
//! - `GET /api/partner-groups/{group_id}/whiteboard`
//! - `POST /api/partner-groups/{group_id}/whiteboard/pins`
//! - `DELETE /api/partner-groups/{group_id}/whiteboard/pins/{event_id}`
//! - `GET/POST /api/partner-groups/{group_id}/invocations`
//! - `POST /api/partner-groups/{group_id}/invocations/{invocation_id}/{approve,reject}`
//! - `POST /api/partner-groups/{group_id}/messages`
//! - `POST /api/partner-groups/{group_id}/turns/{turn_id}/partners/{partner_id}/retry`
//! - `POST /api/partner-groups/{group_id}/rounds/{turn_id}/summary`

use std::collections::HashMap;
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::{RuntimePaths, USER_TOGGLEABLE_TOOL_NAMES};
use deeptutor_partners::channels::{ChannelClient, SlackEventOutcome};
use deeptutor_partners::config::{PartnerConfig, PartnerStore};
use deeptutor_partners::domestic::{DomesticImClient, FeishuEventOutcome};
use deeptutor_partners::matrix::MatrixClient;
use deeptutor_runtime::{ChatMessage, complete_text, resolve_active_llm};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

// ── Phase 6B In-Process Tokio PartnerSupervisor ──────────────────────────

#[derive(Clone)]
struct RunningPartnerHandle {
    cancel: CancellationToken,
    channels: Vec<String>,
    messages_processed: Arc<Mutex<u64>>,
}

fn partner_supervisor() -> &'static Arc<Mutex<HashMap<String, RunningPartnerHandle>>> {
    static SUP: OnceLock<Arc<Mutex<HashMap<String, RunningPartnerHandle>>>> = OnceLock::new();
    SUP.get_or_init(|| Arc::new(Mutex::new(HashMap::new())))
}

fn stop_partner_tasks(partner_id: &str) -> usize {
    let removed = {
        let mut map = partner_supervisor()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.remove(partner_id)
    };
    if let Some(handle) = removed {
        handle.cancel.cancel();
        handle.channels.len()
    } else {
        0
    }
}

fn spawn_partner_supervisor(
    paths: RuntimePaths,
    partner_id: String,
    cfg: PartnerConfig,
) -> Vec<String> {
    stop_partner_tasks(&partner_id);
    let cancel = CancellationToken::new();
    let counter = Arc::new(Mutex::new(0u64));
    let mut spawned_channels = Vec::new();

    for (ch_name, ch_cfg) in &cfg.channels {
        let enabled = ch_cfg
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        if !enabled {
            continue;
        }
        spawned_channels.push(ch_name.clone());

        if ch_name == "telegram" {
            let token = ch_cfg
                .get("token")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            let api_base = ch_cfg
                .get("api_base")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("https://api.telegram.org")
                .to_string();
            if !token.is_empty() {
                let bg_paths = paths.clone();
                let bg_pid = partner_id.clone();
                let bg_cfg = cfg.clone();
                let bg_cancel = cancel.clone();
                let bg_counter = counter.clone();
                tokio::spawn(async move {
                    let Ok(client) = ChannelClient::new() else {
                        return;
                    };
                    let mut offset: Option<i64> = None;
                    loop {
                        if bg_cancel.is_cancelled() {
                            break;
                        }
                        let poll = tokio::select! {
                            () = bg_cancel.cancelled() => break,
                            res = client.telegram_get_updates(&api_base, &token, offset, 5) => res,
                        };
                        match poll {
                            Ok((updates, next_off)) => {
                                offset = next_off;
                                for (_uid, msg) in updates {
                                    let reply =
                                        run_partner_reply(&bg_paths, &bg_pid, &bg_cfg, &msg.text)
                                            .await;
                                    let _ = client
                                        .telegram_send_message(
                                            &api_base,
                                            &token,
                                            &msg.chat_id,
                                            &reply,
                                        )
                                        .await;
                                    let session_key = format!("telegram:{}", msg.chat_id);
                                    record_partner_turn(
                                        &bg_paths,
                                        &bg_pid,
                                        &session_key,
                                        &msg.text,
                                        &reply,
                                    );
                                    if let Ok(mut c) = bg_counter.lock() {
                                        *c += 1;
                                    }
                                }
                                tokio::select! {
                                    () = bg_cancel.cancelled() => break,
                                    () = tokio::time::sleep(Duration::from_millis(120)) => {}
                                }
                            }
                            Err(_) => {
                                tokio::select! {
                                    () = bg_cancel.cancelled() => break,
                                    () = tokio::time::sleep(Duration::from_secs(2)) => {}
                                }
                            }
                        }
                    }
                });
            }
        } else if ch_name == "matrix" {
            let homeserver = ch_cfg
                .get("homeserver")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            let access_token = ch_cfg
                .get("access_token")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            let user_id = ch_cfg
                .get("user_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if !homeserver.is_empty() && !access_token.is_empty() {
                let bg_paths = paths.clone();
                let bg_pid = partner_id.clone();
                let bg_cfg = cfg.clone();
                let bg_cancel = cancel.clone();
                let bg_counter = counter.clone();
                tokio::spawn(async move {
                    let Ok(client) = MatrixClient::new(&homeserver, &access_token, &user_id) else {
                        return;
                    };
                    let mut since: Option<String> = None;
                    loop {
                        if bg_cancel.is_cancelled() {
                            break;
                        }
                        let sync = tokio::select! {
                            () = bg_cancel.cancelled() => break,
                            res = client.sync_once(since.as_deref(), 5_000) => res,
                        };
                        match sync {
                            Ok(batch) => {
                                if !batch.next_batch.is_empty() {
                                    since = Some(batch.next_batch);
                                }
                                for msg in batch.messages {
                                    let reply =
                                        run_partner_reply(&bg_paths, &bg_pid, &bg_cfg, &msg.text)
                                            .await;
                                    let _ =
                                        client.send_room_message(&msg.chat_id, &reply, None).await;
                                    let session_key = format!("matrix:{}", msg.chat_id);
                                    record_partner_turn(
                                        &bg_paths,
                                        &bg_pid,
                                        &session_key,
                                        &msg.text,
                                        &reply,
                                    );
                                    if let Ok(mut c) = bg_counter.lock() {
                                        *c += 1;
                                    }
                                }
                                tokio::select! {
                                    () = bg_cancel.cancelled() => break,
                                    () = tokio::time::sleep(Duration::from_millis(120)) => {}
                                }
                            }
                            Err(_) => {
                                tokio::select! {
                                    () = bg_cancel.cancelled() => break,
                                    () = tokio::time::sleep(Duration::from_secs(2)) => {}
                                }
                            }
                        }
                    }
                });
            }
        }
    }

    let mut map = partner_supervisor()
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    map.insert(
        partner_id,
        RunningPartnerHandle {
            cancel,
            channels: spawned_channels.clone(),
            messages_processed: counter,
        },
    );
    spawned_channels
}

fn verify_simple_hmac_hex(secret: &str, body: &[u8], provided: &str) -> bool {
    let clean = provided
        .trim()
        .strip_prefix("sha256=")
        .unwrap_or(provided.trim());
    let mut h = Sha256::new();
    h.update(secret.as_bytes());
    h.update(b":");
    h.update(body);
    let expected = h
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    expected.eq_ignore_ascii_case(clean)
}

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

fn safe_id(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 128
        && !raw.contains('/')
        && !raw.contains('\\')
        && !raw.contains("..")
        && !raw.contains('\0')
}

fn partner_dir(paths: &RuntimePaths, partner_id: &str) -> PathBuf {
    paths.partners_dir().join(partner_id)
}

fn default_partner_cfg(name: &str) -> PartnerConfig {
    PartnerConfig {
        name: name.to_string(),
        ..Default::default()
    }
}

fn load_partner_checked(
    paths: &RuntimePaths,
    user: &CurrentUser,
    partner_id: &str,
) -> Result<PartnerConfig, Response> {
    if !safe_id(partner_id) {
        return Err(err_resp(StatusCode::BAD_REQUEST, "Invalid partner_id"));
    }
    let store = PartnerStore::new(paths);
    let cfg = store
        .load_config(partner_id)
        .ok()
        .flatten()
        .ok_or_else(|| {
            err_resp(
                StatusCode::NOT_FOUND,
                format!("Partner `{partner_id}` not found"),
            )
        })?;
    if !user.is_admin() && !cfg.owner_id.is_empty() && cfg.owner_id != user.id {
        return Err(err_resp(StatusCode::FORBIDDEN, "Partner access denied"));
    }
    Ok(cfg)
}

fn load_partner_runtime_state(paths: &RuntimePaths, partner_id: &str) -> Value {
    read_json(&partner_dir(paths, partner_id).join("runtime_state.json")).unwrap_or_else(|| {
        json!({
            "running": false,
            "started_at": Value::Null,
            "stopped_at": Value::Null,
            "reload_count": 0,
            "runtime": "rust-native-supervisor",
        })
    })
}

async fn run_partner_reply(
    paths: &RuntimePaths,
    partner_id: &str,
    partner: &PartnerConfig,
    prompt: &str,
) -> String {
    let soul_path = partner_dir(paths, partner_id).join("SOUL.md");
    let soul = fs::read_to_string(&soul_path).unwrap_or_default();
    let system_prompt = if soul.trim().is_empty() {
        format!(
            "You are {}, a helpful DeepTutor learning partner.",
            partner.name
        )
    } else {
        soul
    };
    if let Some(profile) = resolve_active_llm(paths, None)
        && let Ok(client) = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(45))
            .build()
    {
        let msgs = vec![
            ChatMessage::system(system_prompt),
            ChatMessage::user(prompt),
        ];
        if let Ok((reply, _)) =
            complete_text(&client, &profile, &msgs, CancellationToken::new()).await
            && !reply.trim().is_empty()
        {
            return reply;
        }
    }
    format!(
        "[{}] Received: {}. (Rust partner runtime ready; configure an LLM profile in Settings for generative replies.)",
        partner.name,
        prompt.trim()
    )
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 1: Partners Runtime, Navigation, Onboarding, Sessions & Chat
// ═══════════════════════════════════════════════════════════════════════════

pub async fn partner_soul_sources_handler(paths: RuntimePaths) -> Response {
    let store = PartnerStore::new(&paths);
    let souls = store.list_souls().unwrap_or_default();
    let sources: Vec<Value> = souls
        .into_iter()
        .map(|s| {
            json!({
                "id": s.id,
                "name": s.name,
                "description": s.content.lines().next().unwrap_or(""),
                "source": "library",
            })
        })
        .collect();
    Json(json!({ "sources": sources })).into_response()
}

pub async fn partner_navigation_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let store = PartnerStore::new(&paths);
    let mut partners = Vec::new();
    let mut sessions = Vec::new();
    for pid in store.list_partner_ids() {
        if let Ok(Some(p)) = store.load_config(&pid)
            && (user.is_admin() || p.owner_id.is_empty() || p.owner_id == user.id)
        {
            let rt = load_partner_runtime_state(&paths, &pid);
            let display_name = if p.name.is_empty() {
                pid.clone()
            } else {
                p.name.clone()
            };
            partners.push(json!({
                "partner_id": pid,
                "id": pid,
                "name": display_name,
                "description": p.description,
                "emoji": p.emoji,
                "color": p.color,
                "avatar": p.avatar,
                "can_manage": user.is_admin() || p.owner_id.is_empty() || p.owner_id == user.id,
                "running": rt["running"].as_bool().unwrap_or(false),
            }));
            if let Some(sess_arr) = read_json(&partner_dir(&paths, &pid).join("sessions.json"))
                .and_then(|v| v.as_array().cloned())
            {
                for row in sess_arr {
                    if row["archived"].as_bool().unwrap_or(false) {
                        continue;
                    }
                    let sk = row["session_key"].as_str().unwrap_or("default").to_string();
                    let title: String = row["title"]
                        .as_str()
                        .or_else(|| row["last_message"].as_str())
                        .unwrap_or("")
                        .chars()
                        .take(160)
                        .collect();
                    let updated_at = row["updated_at"]
                        .as_f64()
                        .or_else(|| row["created_at"].as_f64())
                        .unwrap_or(0.0);
                    sessions.push(json!({
                        "kind": "partner",
                        "owner_id": pid,
                        "owner_name": display_name,
                        "session_key": sk,
                        "title": title,
                        "updated_at": updated_at,
                    }));
                }
            }
        }
    }
    let groups = list_groups_raw(&paths);
    for grp in &groups {
        let gid = grp["group_id"]
            .as_str()
            .or_else(|| grp["id"].as_str())
            .unwrap_or("")
            .to_string();
        let gname = grp["name"].as_str().unwrap_or(&gid).to_string();
        if gid.is_empty() {
            continue;
        }
        if let Some(sess_arr) = read_json(&group_dir(&paths, &gid).join("sessions.json"))
            .and_then(|v| v.as_array().cloned())
        {
            for row in sess_arr {
                if row["archived"].as_bool().unwrap_or(false) {
                    continue;
                }
                let sk = row["session_key"].as_str().unwrap_or("default").to_string();
                let title: String = row["title"]
                    .as_str()
                    .or_else(|| row["last_message"].as_str())
                    .unwrap_or("")
                    .chars()
                    .take(160)
                    .collect();
                let updated_at = row["updated_at"]
                    .as_f64()
                    .or_else(|| row["created_at"].as_f64())
                    .unwrap_or(0.0);
                sessions.push(json!({
                    "kind": "group",
                    "owner_id": gid,
                    "owner_name": gname,
                    "session_key": sk,
                    "title": title,
                    "updated_at": updated_at,
                }));
            }
        }
    }
    sessions.sort_by(|a, b| {
        b["updated_at"]
            .as_f64()
            .unwrap_or(0.0)
            .partial_cmp(&a["updated_at"].as_f64().unwrap_or(0.0))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    Json(json!({
        "partners": partners,
        "groups": groups,
        "sessions": sessions,
        "unavailable": [],
        "has_partners": !partners.is_empty(),
    }))
    .into_response()
}

pub async fn partner_consultation_session_handler(paths: RuntimePaths) -> Response {
    let path = paths.partners_dir().join("_consultation_session.json");
    let session = read_json(&path).unwrap_or_else(|| {
        let val = json!({
            "session_id": format!("partner_consult_{}", &Uuid::new_v4().simple().to_string()[..10]),
            "created_at": now_ts(),
        });
        let _ = write_json(&path, &val);
        val
    });
    Json(session).into_response()
}

pub async fn partner_recent_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let store = PartnerStore::new(&paths);
    let mut items = Vec::new();
    for pid in store.list_partner_ids() {
        if items.len() >= 10 {
            break;
        }
        if let Ok(Some(p)) = store.load_config(&pid)
            && (user.is_admin() || p.owner_id.is_empty() || p.owner_id == user.id)
        {
            let rt = load_partner_runtime_state(&paths, &pid);
            items.push(json!({
                "id": pid,
                "name": p.name,
                "emoji": p.emoji,
                "running": rt["running"].as_bool().unwrap_or(false),
            }));
        }
    }
    Json(json!({ "partners": items })).into_response()
}

pub async fn partner_tool_options_handler() -> Response {
    let tools: Vec<Value> = USER_TOGGLEABLE_TOOL_NAMES
        .iter()
        .map(|name| json!({ "name": name, "enabled_by_default": true }))
        .collect();
    Json(json!({ "tools": tools })).into_response()
}

pub async fn partner_commands_palette_handler() -> Response {
    Json(json!({
        "commands": [
            { "command": "/new", "description": "Start a new conversation session" },
            { "command": "/reset", "description": "Reset current partner session context" },
            { "command": "/status", "description": "Inspect partner runtime and channels status" },
            { "command": "/soul", "description": "Inspect active SOUL.md persona prompt" },
            { "command": "/help", "description": "List available partner commands" }
        ]
    }))
    .into_response()
}

pub async fn partner_get_draft_handler(paths: RuntimePaths, draft_id: String) -> Response {
    if !safe_id(&draft_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid draft_id");
    }
    let path = paths
        .partners_dir()
        .join("_drafts")
        .join(format!("{draft_id}.json"));
    let Some(val) = read_json(&path) else {
        return err_resp(StatusCode::NOT_FOUND, "Partner draft not found");
    };
    Json(val).into_response()
}

pub async fn partner_confirm_draft_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    draft_id: String,
    payload: Map<String, Value>,
) -> Response {
    if !safe_id(&draft_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid draft_id");
    }
    let draft_path = paths
        .partners_dir()
        .join("_drafts")
        .join(format!("{draft_id}.json"));
    let draft = read_json(&draft_path).unwrap_or_else(|| Value::Object(payload.clone()));
    let name = payload
        .get("name")
        .or_else(|| draft.get("name"))
        .and_then(Value::as_str)
        .unwrap_or("New Partner")
        .to_string();
    let id = payload
        .get("id")
        .or_else(|| draft.get("id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| format!("partner_{}", &Uuid::new_v4().simple().to_string()[..8]));
    let store = PartnerStore::new(&paths);
    let mut cfg = default_partner_cfg(&name);
    cfg.owner_id = user.id.clone();
    if let Err(e) = store.save_config(&id, &cfg) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }
    let _ = fs::remove_file(&draft_path);
    Json(json!({ "id": id, "name": cfg.name, "confirmed": true })).into_response()
}

pub async fn partner_start_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    let cfg = match load_partner_checked(&paths, &user, &partner_id) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let active_channels = spawn_partner_supervisor(paths.clone(), partner_id.clone(), cfg);
    let mut st = load_partner_runtime_state(&paths, &partner_id);
    st["running"] = json!(true);
    st["started_at"] = json!(now_ts());
    st["partner_id"] = json!(partner_id);
    st["active_channels"] = json!(active_channels);
    let _ = write_json(
        &partner_dir(&paths, &partner_id).join("runtime_state.json"),
        &st,
    );
    Json(json!({
        "partner_id": partner_id,
        "status": "running",
        "running": true,
        "active_channels": active_channels,
        "runtime": "rust-tokio-supervisor",
    }))
    .into_response()
}

pub async fn partner_stop_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let stopped_tasks = stop_partner_tasks(&partner_id);
    let mut st = load_partner_runtime_state(&paths, &partner_id);
    st["running"] = json!(false);
    st["stopped_at"] = json!(now_ts());
    let _ = write_json(
        &partner_dir(&paths, &partner_id).join("runtime_state.json"),
        &st,
    );
    Json(json!({
        "partner_id": partner_id,
        "status": "stopped",
        "running": false,
        "stopped_tasks": stopped_tasks,
    }))
    .into_response()
}

/// Phase 6B real inbound IM webhook intake (`POST /api/partners/{partner_id}/webhook/{channel}`).
/// Verifies channel-specific HMAC / verification tokens, runs `run_partner_reply`, records history,
/// and optionally dispatches outbound replies.
pub async fn partner_inbound_webhook_handler(
    paths: RuntimePaths,
    partner_id: String,
    channel: String,
    headers: HeaderMap,
    raw_body: Vec<u8>,
) -> Response {
    if !safe_id(&partner_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid partner_id");
    }
    let store = PartnerStore::new(&paths);
    let Ok(Some(cfg)) = store.load_config(&partner_id) else {
        return err_resp(
            StatusCode::NOT_FOUND,
            format!("Partner `{partner_id}` not found"),
        );
    };
    let ch_key = channel.trim().to_ascii_lowercase();
    let ch_cfg = cfg.channels.get(&ch_key).cloned().unwrap_or(json!({}));
    let payload: Value = serde_json::from_slice(&raw_body).unwrap_or(json!({}));

    match ch_key.as_str() {
        "slack" => {
            let secret = ch_cfg
                .get("signing_secret")
                .and_then(Value::as_str)
                .unwrap_or("");
            if !secret.is_empty() {
                let ts = headers
                    .get("x-slack-request-timestamp")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                let sig = headers
                    .get("x-slack-signature")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                if !ChannelClient::slack_verify_signature(secret, ts, &raw_body, sig) {
                    return err_resp(StatusCode::UNAUTHORIZED, "Invalid Slack HMAC signature");
                }
            }
            match ChannelClient::slack_parse_event(&payload) {
                SlackEventOutcome::UrlVerification { challenge } => {
                    Json(json!({ "challenge": challenge })).into_response()
                }
                SlackEventOutcome::Message(msg) => {
                    let reply = run_partner_reply(&paths, &partner_id, &cfg, &msg.text).await;
                    let (turn_id, _) = record_partner_turn(
                        &paths,
                        &partner_id,
                        &format!("slack:{}", msg.chat_id),
                        &msg.text,
                        &reply,
                    );
                    Json(json!({
                        "ok": true,
                        "channel": "slack",
                        "turn_id": turn_id,
                        "reply": reply,
                    }))
                    .into_response()
                }
                SlackEventOutcome::Ignored => {
                    Json(json!({ "ok": true, "ignored": true })).into_response()
                }
            }
        }
        "feishu" => {
            let vtoken = ch_cfg.get("verification_token").and_then(Value::as_str);
            match DomesticImClient::feishu_parse_callback(&payload, vtoken) {
                Ok(FeishuEventOutcome::UrlVerification { challenge }) => {
                    Json(json!({ "challenge": challenge })).into_response()
                }
                Ok(FeishuEventOutcome::Message(msg)) => {
                    let reply = run_partner_reply(&paths, &partner_id, &cfg, &msg.text).await;
                    let (turn_id, _) = record_partner_turn(
                        &paths,
                        &partner_id,
                        &format!("feishu:{}", msg.chat_id),
                        &msg.text,
                        &reply,
                    );
                    Json(json!({
                        "ok": true,
                        "channel": "feishu",
                        "turn_id": turn_id,
                        "reply": reply,
                    }))
                    .into_response()
                }
                Ok(FeishuEventOutcome::Ignored) => {
                    Json(json!({ "ok": true, "ignored": true })).into_response()
                }
                Err(err) => err_resp(StatusCode::UNAUTHORIZED, err.to_string()),
            }
        }
        _ => {
            let secret = ch_cfg
                .get("secret")
                .or_else(|| ch_cfg.get("webhook_secret"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if !secret.is_empty() {
                let sig = headers
                    .get("x-webhook-signature")
                    .or_else(|| headers.get("x-signature"))
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("");
                if !verify_simple_hmac_hex(secret, &raw_body, sig) {
                    return err_resp(StatusCode::UNAUTHORIZED, "Invalid webhook HMAC signature");
                }
            }
            let text = payload
                .get("text")
                .or_else(|| payload.pointer("/text/content"))
                .or_else(|| payload.get("content"))
                .or_else(|| payload.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if text.is_empty() {
                return Json(json!({ "ok": true, "ignored": true })).into_response();
            }
            let chat_id = payload
                .get("chat_id")
                .or_else(|| payload.get("conversationId"))
                .or_else(|| payload.get("sender_id"))
                .and_then(Value::as_str)
                .unwrap_or("default");
            let reply = run_partner_reply(&paths, &partner_id, &cfg, &text).await;
            let (turn_id, _) = record_partner_turn(
                &paths,
                &partner_id,
                &format!("{ch_key}:{chat_id}"),
                &text,
                &reply,
            );
            if let Some(outbound) = ch_cfg
                .get("outbound_url")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && let Ok(client) = ChannelClient::new()
            {
                let _ = client
                    .webhook_send_message(
                        outbound,
                        &json!({
                            "partner_id": partner_id,
                            "channel": ch_key,
                            "chat_id": chat_id,
                            "text": reply,
                            "turn_id": turn_id,
                        }),
                    )
                    .await;
            }
            Json(json!({
                "ok": true,
                "channel": ch_key,
                "turn_id": turn_id,
                "reply": reply,
            }))
            .into_response()
        }
    }
}

pub async fn partner_channels_reload_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    let cfg = match load_partner_checked(&paths, &user, &partner_id) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let mut st = load_partner_runtime_state(&paths, &partner_id);
    let cnt = st["reload_count"].as_u64().unwrap_or(0) + 1;
    st["reload_count"] = json!(cnt);
    st["reloaded_at"] = json!(now_ts());
    let _ = write_json(
        &partner_dir(&paths, &partner_id).join("runtime_state.json"),
        &st,
    );
    let enabled_channels: Vec<String> = cfg
        .channels
        .iter()
        .filter(|(_, v)| v.get("enabled").and_then(Value::as_bool).unwrap_or(false))
        .map(|(k, _)| k.clone())
        .collect();
    Json(json!({
        "partner_id": partner_id,
        "reloaded": true,
        "reload_count": cnt,
        "channels": enabled_channels,
    }))
    .into_response()
}

pub async fn partner_channels_status_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    let cfg = match load_partner_checked(&paths, &user, &partner_id) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let st = load_partner_runtime_state(&paths, &partner_id);
    let (live_running, messages_processed) = {
        let map = partner_supervisor()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        match map.get(&partner_id) {
            Some(h) => (
                !h.cancel.is_cancelled(),
                *h.messages_processed
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()),
            ),
            None => (false, 0),
        }
    };
    let running = live_running || st["running"].as_bool().unwrap_or(false);
    let mut channels = Map::new();
    for (ch_name, ch_cfg) in &cfg.channels {
        let enabled = ch_cfg
            .get("enabled")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        channels.insert(
            ch_name.clone(),
            json!({
                "enabled": enabled,
                "connected": running && enabled,
                "live_supervisor": live_running && enabled,
                "state": if running && enabled { "connected" } else if enabled { "stopped" } else { "disabled" },
            }),
        );
    }
    Json(json!({
        "partner_id": partner_id,
        "running": running,
        "live_supervisor": live_running,
        "messages_processed": messages_processed,
        "channels": channels,
    }))
    .into_response()
}

pub async fn partner_weixin_qr_start_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let session_id = format!("wxqr_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let rec = json!({
        "session_id": session_id,
        "partner_id": partner_id,
        "status": "pending_scan",
        "qr_url": format!("weixin://login/deeptutor/{session_id}"),
        "created_at": now_ts(),
        "expires_in": 300,
    });
    let _ = write_json(
        &partner_dir(&paths, &partner_id)
            .join("weixin_qr")
            .join(format!("{session_id}.json")),
        &rec,
    );
    Json(rec).into_response()
}

pub async fn partner_weixin_qr_poll_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    session_id: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    if !safe_id(&session_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid session_id");
    }
    let path = partner_dir(&paths, &partner_id)
        .join("weixin_qr")
        .join(format!("{session_id}.json"));
    let Some(val) = read_json(&path) else {
        return err_resp(StatusCode::NOT_FOUND, "Weixin QR session not found");
    };
    Json(val).into_response()
}

pub async fn partner_onboarding_start_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    payload: Map<String, Value>,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let session_id = format!("onb_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let channel = payload
        .get("channel")
        .and_then(Value::as_str)
        .unwrap_or("webhook")
        .to_string();
    let rec = json!({
        "session_id": session_id,
        "partner_id": partner_id,
        "channel": channel,
        "status": "ready",
        "config": payload,
        "created_at": now_ts(),
    });
    let _ = write_json(
        &partner_dir(&paths, &partner_id)
            .join("onboarding")
            .join(format!("{session_id}.json")),
        &rec,
    );
    Json(rec).into_response()
}

pub async fn partner_onboarding_get_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    session_id: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    if !safe_id(&session_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid session_id");
    }
    let path = partner_dir(&paths, &partner_id)
        .join("onboarding")
        .join(format!("{session_id}.json"));
    let Some(val) = read_json(&path) else {
        return err_resp(StatusCode::NOT_FOUND, "Onboarding session not found");
    };
    Json(val).into_response()
}

pub async fn partner_onboarding_delete_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    session_id: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    if !safe_id(&session_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid session_id");
    }
    let path = partner_dir(&paths, &partner_id)
        .join("onboarding")
        .join(format!("{session_id}.json"));
    let _ = fs::remove_file(&path);
    Json(json!({ "deleted": true, "session_id": session_id })).into_response()
}

pub async fn partner_onboarding_apply_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    session_id: String,
    payload: Map<String, Value>,
) -> Response {
    let mut cfg = match load_partner_checked(&paths, &user, &partner_id) {
        Ok(c) => c,
        Err(r) => return r,
    };
    if !safe_id(&session_id) {
        return err_resp(StatusCode::BAD_REQUEST, "Invalid session_id");
    }
    let path = partner_dir(&paths, &partner_id)
        .join("onboarding")
        .join(format!("{session_id}.json"));
    let Some(mut sess) = read_json(&path) else {
        return err_resp(StatusCode::NOT_FOUND, "Onboarding session not found");
    };
    let channel = sess["channel"].as_str().unwrap_or("webhook").to_string();
    let mut ch_obj = Map::new();
    ch_obj.insert("enabled".to_string(), json!(true));
    for (k, v) in payload {
        ch_obj.insert(k, v);
    }
    cfg.channels.insert(channel.clone(), Value::Object(ch_obj));
    let store = PartnerStore::new(&paths);
    let _ = store.save_config(&partner_id, &cfg);
    sess["status"] = json!("applied");
    let _ = write_json(&path, &sess);
    Json(json!({
        "applied": true,
        "partner_id": partner_id,
        "channel": channel,
        "session_id": session_id,
    }))
    .into_response()
}

pub async fn partner_workspaces_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let dir = partner_dir(&paths, &partner_id).join("workspaces");
    let mut items = Vec::new();
    if let Ok(rd) = fs::read_dir(&dir) {
        for ent in rd.flatten() {
            items.push(json!({
                "name": ent.file_name().to_string_lossy().to_string(),
                "is_dir": ent.path().is_dir(),
            }));
        }
    }
    Json(json!({ "partner_id": partner_id, "workspaces": items })).into_response()
}

pub async fn partner_list_assets_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let path = partner_dir(&paths, &partner_id).join("assets.json");
    let assets = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    Json(json!({ "partner_id": partner_id, "assets": assets })).into_response()
}

pub async fn partner_add_asset_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    payload: Map<String, Value>,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let path = partner_dir(&paths, &partner_id).join("assets.json");
    let mut assets = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let asset_type = payload
        .get("asset_type")
        .or_else(|| payload.get("type"))
        .and_then(Value::as_str)
        .unwrap_or("skill")
        .to_string();
    let name = payload
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_string();
    if name.is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "Asset name is required");
    }
    let item = json!({
        "asset_type": asset_type,
        "name": name,
        "added_at": now_ts(),
        "metadata": payload,
    });
    assets.retain(|a| {
        !(a["asset_type"].as_str() == Some(asset_type.as_str())
            && a["name"].as_str() == Some(name.as_str()))
    });
    assets.push(item.clone());
    let _ = write_json(&path, &Value::Array(assets));
    Json(item).into_response()
}

pub async fn partner_delete_asset_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    asset_type: String,
    name: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let path = partner_dir(&paths, &partner_id).join("assets.json");
    let mut assets = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let before = assets.len();
    assets.retain(|a| {
        !(a["asset_type"].as_str() == Some(asset_type.as_str())
            && a["name"].as_str() == Some(name.as_str()))
    });
    if assets.len() == before {
        return err_resp(StatusCode::NOT_FOUND, "Partner asset not found");
    }
    let _ = write_json(&path, &Value::Array(assets));
    Json(json!({ "deleted": true, "asset_type": asset_type, "name": name })).into_response()
}

pub async fn partner_create_link_code_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let code = Uuid::new_v4().simple().to_string()[..6].to_ascii_uppercase();
    let path = partner_dir(&paths, &partner_id).join("links.json");
    let mut links = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let entry = json!({
        "key": format!("code:{code}"),
        "code": code,
        "user_id": user.id,
        "status": "pending",
        "created_at": now_ts(),
        "expires_at": now_ts() + 600.0,
    });
    links.push(entry.clone());
    let _ = write_json(&path, &Value::Array(links));
    Json(entry).into_response()
}

pub async fn partner_list_links_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let path = partner_dir(&paths, &partner_id).join("links.json");
    let links = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    Json(json!({ "partner_id": partner_id, "links": links })).into_response()
}

pub async fn partner_delete_link_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    key: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let path = partner_dir(&paths, &partner_id).join("links.json");
    let mut links = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let before = links.len();
    links.retain(|l| l["key"].as_str() != Some(key.as_str()));
    if links.len() == before {
        return err_resp(StatusCode::NOT_FOUND, "Link not found");
    }
    let _ = write_json(&path, &Value::Array(links));
    Json(json!({ "deleted": true, "key": key })).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct PartnerHistoryQuery {
    #[serde(default)]
    pub session_key: Option<String>,
    #[serde(default = "default_hist_limit")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

fn default_hist_limit() -> usize {
    100
}

fn partner_history_path(paths: &RuntimePaths, partner_id: &str) -> PathBuf {
    partner_dir(paths, partner_id).join("history.json")
}

pub async fn partner_history_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    query: PartnerHistoryQuery,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let all = read_json(&partner_history_path(&paths, &partner_id))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let filtered: Vec<Value> = all
        .into_iter()
        .filter(|m| {
            query
                .session_key
                .as_deref()
                .is_none_or(|sk| m["session_key"].as_str().unwrap_or("default") == sk)
        })
        .collect();
    let total = filtered.len();
    let limit = query.limit.clamp(1, 500);
    let page: Vec<Value> = filtered
        .into_iter()
        .skip(query.offset)
        .take(limit)
        .collect();
    Json(json!({
        "partner_id": partner_id,
        "messages": page,
        "total": total,
        "offset": query.offset,
        "limit": limit,
        "has_more": query.offset + page.len() < total,
    }))
    .into_response()
}

pub async fn partner_get_task_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    job_id: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let path = partner_dir(&paths, &partner_id).join("scheduled_tasks.json");
    let tasks = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    if let Some(t) = tasks
        .into_iter()
        .find(|t| t["id"].as_str() == Some(job_id.as_str()))
    {
        return Json(t).into_response();
    }
    err_resp(StatusCode::NOT_FOUND, "Scheduled task not found")
}

pub async fn partner_create_task_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    mut payload: Map<String, Value>,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let path = partner_dir(&paths, &partner_id).join("scheduled_tasks.json");
    let mut tasks = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let job_id = format!("job_{}", &Uuid::new_v4().simple().to_string()[..10]);
    payload.insert("id".to_string(), json!(job_id));
    payload.insert("partner_id".to_string(), json!(partner_id));
    payload.entry("enabled".to_string()).or_insert(json!(true));
    payload.insert("created_at".to_string(), json!(now_ts()));
    let val = Value::Object(payload);
    tasks.push(val.clone());
    let _ = write_json(&path, &Value::Array(tasks));
    (StatusCode::CREATED, Json(val)).into_response()
}

pub async fn partner_update_task_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    job_id: String,
    payload: Map<String, Value>,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let path = partner_dir(&paths, &partner_id).join("scheduled_tasks.json");
    let mut tasks = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let Some(slot) = tasks
        .iter_mut()
        .find(|t| t["id"].as_str() == Some(job_id.as_str()))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Scheduled task not found");
    };
    if let Some(obj) = slot.as_object_mut() {
        for (k, v) in payload {
            if k != "id" {
                obj.insert(k, v);
            }
        }
        obj.insert("updated_at".to_string(), json!(now_ts()));
    }
    let updated = slot.clone();
    let _ = write_json(&path, &Value::Array(tasks));
    Json(updated).into_response()
}

pub async fn partner_get_web_continuity_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let path = partner_dir(&paths, &partner_id).join("web_continuity.json");
    let val = read_json(&path).unwrap_or_else(|| json!({ "enabled": true, "mode": "shared" }));
    Json(val).into_response()
}

pub async fn partner_put_web_continuity_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    payload: Value,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let path = partner_dir(&paths, &partner_id).join("web_continuity.json");
    let _ = write_json(&path, &payload);
    Json(payload).into_response()
}

fn partner_sessions_path(paths: &RuntimePaths, partner_id: &str) -> PathBuf {
    partner_dir(paths, partner_id).join("sessions.json")
}

fn load_partner_sessions(paths: &RuntimePaths, partner_id: &str) -> Vec<Value> {
    read_json(&partner_sessions_path(paths, partner_id))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_else(|| {
            vec![json!({
                "session_key": "default",
                "title": "Main Conversation",
                "archived": false,
                "active": true,
                "updated_at": now_ts(),
            })]
        })
}

pub async fn partner_list_sessions_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let sessions = load_partner_sessions(&paths, &partner_id);
    Json(json!({ "partner_id": partner_id, "sessions": sessions })).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct PartnerSessionActionPayload {
    #[serde(default)]
    pub session_key: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
}

pub async fn partner_session_action_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    action: &'static str,
    payload: PartnerSessionActionPayload,
) -> Response {
    if let Err(r) = load_partner_checked(&paths, &user, &partner_id) {
        return r;
    }
    let mut sessions = load_partner_sessions(&paths, &partner_id);
    let key = payload.session_key.unwrap_or_else(|| "default".to_string());
    let result = match action {
        "archive" => {
            if let Some(s) = sessions
                .iter_mut()
                .find(|s| s["session_key"].as_str() == Some(key.as_str()))
            {
                s["archived"] = json!(true);
                s["active"] = json!(false);
            }
            let new_key = format!("sess_{}", &Uuid::new_v4().simple().to_string()[..8]);
            let fresh = json!({
                "session_key": new_key,
                "title": payload.title.unwrap_or_else(|| "New Session".to_string()),
                "archived": false,
                "active": true,
                "updated_at": now_ts(),
            });
            sessions.push(fresh.clone());
            json!({ "archived": key, "active_session": fresh })
        }
        "resume" => {
            for s in &mut sessions {
                let is_target = s["session_key"].as_str() == Some(key.as_str());
                s["active"] = json!(is_target);
                if is_target {
                    s["archived"] = json!(false);
                }
            }
            json!({ "resumed": key, "active_session_key": key })
        }
        "branch" => {
            let new_key = format!("branch_{}", &Uuid::new_v4().simple().to_string()[..8]);
            let branched = json!({
                "session_key": new_key,
                "parent_session_key": key,
                "title": payload.title.unwrap_or_else(|| format!("Branch of {key}")),
                "archived": false,
                "active": true,
                "updated_at": now_ts(),
            });
            for s in &mut sessions {
                s["active"] = json!(false);
            }
            sessions.push(branched.clone());
            json!({ "branched": true, "session": branched })
        }
        "delete" => {
            sessions.retain(|s| s["session_key"].as_str() != Some(key.as_str()));
            json!({ "deleted": true, "session_key": key })
        }
        _ => json!({ "ok": true }),
    };
    let _ = write_json(
        &partner_sessions_path(&paths, &partner_id),
        &Value::Array(sessions),
    );
    Json(result).into_response()
}

#[derive(Debug, Deserialize)]
pub struct PartnerChatPayload {
    pub content: String,
    #[serde(default = "default_session_key")]
    pub session_key: String,
}

fn default_session_key() -> String {
    "default".to_string()
}

fn record_partner_turn(
    paths: &RuntimePaths,
    partner_id: &str,
    session_key: &str,
    user_msg: &str,
    assistant_msg: &str,
) -> (String, Value) {
    let turn_id = format!("pt_{}", &Uuid::new_v4().simple().to_string()[..10]);
    let hist_path = partner_history_path(paths, partner_id);
    let mut history = read_json(&hist_path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let ts = now_ts();
    history.push(json!({
        "id": format!("{turn_id}_u"),
        "turn_id": turn_id,
        "session_key": session_key,
        "role": "user",
        "content": user_msg,
        "ts": ts,
    }));
    let reply_entry = json!({
        "id": format!("{turn_id}_a"),
        "turn_id": turn_id,
        "session_key": session_key,
        "role": "assistant",
        "content": assistant_msg,
        "ts": now_ts(),
    });
    history.push(reply_entry.clone());
    let _ = write_json(&hist_path, &Value::Array(history));
    (turn_id, reply_entry)
}

pub async fn partner_chat_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    payload: PartnerChatPayload,
) -> Response {
    let cfg = match load_partner_checked(&paths, &user, &partner_id) {
        Ok(c) => c,
        Err(r) => return r,
    };
    if payload.content.trim().is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "Message content cannot be empty");
    }
    let reply = run_partner_reply(&paths, &partner_id, &cfg, &payload.content).await;
    let (turn_id, _) = record_partner_turn(
        &paths,
        &partner_id,
        &payload.session_key,
        &payload.content,
        &reply,
    );
    Json(json!({
        "partner_id": partner_id,
        "session_key": payload.session_key,
        "turn_id": turn_id,
        "response": reply,
    }))
    .into_response()
}

pub async fn partner_chat_stream_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    partner_id: String,
    payload: PartnerChatPayload,
) -> Response {
    let cfg = match load_partner_checked(&paths, &user, &partner_id) {
        Ok(c) => c,
        Err(r) => return r,
    };
    let reply = run_partner_reply(&paths, &partner_id, &cfg, &payload.content).await;
    let (turn_id, _) = record_partner_turn(
        &paths,
        &partner_id,
        &payload.session_key,
        &payload.content,
        &reply,
    );
    let events: Vec<Result<Event, Infallible>> = vec![
        Ok(Event::default()
            .event("content")
            .data(json!({ "type": "content", "content": reply, "turn_id": turn_id }).to_string())),
        Ok(Event::default().event("done").data(
            json!({
                "type": "done",
                "partner_id": partner_id,
                "turn_id": turn_id,
                "response": reply,
            })
            .to_string(),
        )),
    ];
    Sse::new(futures_util::stream::iter(events))
        .keep_alive(KeepAlive::default())
        .into_response()
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 2: Partner Groups (`deeptutor/api/routers/partner_groups.py`, 21 routes)
// ═══════════════════════════════════════════════════════════════════════════

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PartnerGroupRecord {
    id: String,
    name: String,
    description: String,
    member_ids: Vec<String>,
    discussion_mode: String,
    shared_memory: String,
    emoji: String,
    color: String,
    created_at: f64,
    updated_at: f64,
}

fn groups_dir(paths: &RuntimePaths) -> PathBuf {
    paths.partners_dir().join("_groups")
}

fn group_dir(paths: &RuntimePaths, group_id: &str) -> PathBuf {
    groups_dir(paths).join(group_id)
}

fn load_group(paths: &RuntimePaths, group_id: &str) -> Option<PartnerGroupRecord> {
    if !safe_id(group_id) {
        return None;
    }
    let raw = fs::read_to_string(group_dir(paths, group_id).join("group.json")).ok()?;
    serde_json::from_str(&raw).ok()
}

fn save_group(paths: &RuntimePaths, grp: &PartnerGroupRecord) -> Result<(), String> {
    let dir = group_dir(paths, &grp.id);
    fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let text = serde_json::to_string_pretty(grp).map_err(|e| e.to_string())?;
    fs::write(dir.join("group.json"), text).map_err(|e| e.to_string())
}

fn list_groups_raw(paths: &RuntimePaths) -> Vec<Value> {
    let Ok(rd) = fs::read_dir(groups_dir(paths)) else {
        return Vec::new();
    };
    let mut rows = Vec::new();
    for ent in rd.flatten() {
        if ent.path().is_dir()
            && let Some(mut val) = read_json(&ent.path().join("group.json"))
        {
            if let Some(obj) = val.as_object_mut() {
                if !obj.contains_key("group_id")
                    && let Some(id_val) = obj.get("id").cloned()
                {
                    obj.insert("group_id".to_string(), id_val);
                }
                obj.entry("owner_id")
                    .or_insert_with(|| json!("local-admin"));
                obj.entry("members").or_insert_with(|| json!([]));
                obj.entry("version").or_insert_with(|| json!(1));
            }
            rows.push(val);
        }
    }
    rows.sort_by(|a, b| {
        b["updated_at"]
            .as_f64()
            .unwrap_or(0.0)
            .partial_cmp(&a["updated_at"].as_f64().unwrap_or(0.0))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    rows
}

pub async fn partner_groups_list_handler(paths: RuntimePaths) -> Response {
    Json(list_groups_raw(&paths)).into_response()
}

pub async fn partner_groups_discussion_modes_handler() -> Response {
    Json(json!([
        {
            "id": "panel_parallel",
            "name": "Panel Parallel",
            "description": "All mentioned partners respond independently in parallel."
        },
        {
            "id": "round_robin",
            "name": "Round Robin",
            "description": "Partners take turns building on each other's responses."
        },
        {
            "id": "debate",
            "name": "Structured Debate",
            "description": "Partners examine opposing perspectives before synthesizing."
        }
    ]))
    .into_response()
}

pub async fn partner_groups_shared_memory_types_handler() -> Response {
    Json(json!([
        {
            "id": "whiteboard",
            "name": "Shared Whiteboard",
            "description": "Pinned highlights visible to all group members."
        },
        {
            "id": "none",
            "name": "No Shared Memory",
            "description": "Each partner sees only the current conversation thread."
        }
    ]))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct CreatePartnerGroupPayload {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub member_ids: Vec<String>,
    #[serde(default = "default_panel_mode")]
    pub discussion_mode: String,
    #[serde(default = "default_whiteboard")]
    pub shared_memory: String,
    #[serde(default = "default_group_emoji")]
    pub emoji: String,
    #[serde(default = "default_group_color")]
    pub color: String,
}

fn default_panel_mode() -> String {
    "panel_parallel".to_string()
}

fn default_whiteboard() -> String {
    "whiteboard".to_string()
}

fn default_group_emoji() -> String {
    "👥".to_string()
}

fn default_group_color() -> String {
    "#6366f1".to_string()
}

pub async fn partner_groups_create_handler(
    paths: RuntimePaths,
    payload: CreatePartnerGroupPayload,
) -> Response {
    if payload.name.trim().is_empty() || payload.member_ids.len() < 2 {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Partner Group requires a non-empty name and at least 2 member_ids",
        );
    }
    let now = now_ts();
    let grp = PartnerGroupRecord {
        id: format!("pg_{}", &Uuid::new_v4().simple().to_string()[..10]),
        name: payload.name.trim().to_string(),
        description: payload.description,
        member_ids: payload.member_ids,
        discussion_mode: payload.discussion_mode,
        shared_memory: payload.shared_memory,
        emoji: payload.emoji,
        color: payload.color,
        created_at: now,
        updated_at: now,
    };
    if let Err(e) = save_group(&paths, &grp) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(grp).into_response()
}

pub async fn partner_groups_get_handler(paths: RuntimePaths, group_id: String) -> Response {
    let Some(grp) = load_group(&paths, &group_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    };
    Json(grp).into_response()
}

#[derive(Debug, Deserialize)]
pub struct UpdatePartnerGroupPayload {
    pub name: Option<String>,
    pub description: Option<String>,
    pub member_ids: Option<Vec<String>>,
    pub discussion_mode: Option<String>,
    pub shared_memory: Option<String>,
    pub emoji: Option<String>,
    pub color: Option<String>,
}

pub async fn partner_groups_patch_handler(
    paths: RuntimePaths,
    group_id: String,
    payload: UpdatePartnerGroupPayload,
) -> Response {
    let Some(mut grp) = load_group(&paths, &group_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    };
    if let Some(n) = payload.name {
        if n.trim().is_empty() {
            return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "name cannot be empty");
        }
        grp.name = n.trim().to_string();
    }
    if let Some(d) = payload.description {
        grp.description = d;
    }
    if let Some(m) = payload.member_ids {
        if m.len() < 2 {
            return err_resp(
                StatusCode::UNPROCESSABLE_ENTITY,
                "member_ids must contain at least 2 partners",
            );
        }
        grp.member_ids = m;
    }
    if let Some(dm) = payload.discussion_mode {
        grp.discussion_mode = dm;
    }
    if let Some(sm) = payload.shared_memory {
        grp.shared_memory = sm;
    }
    if let Some(e) = payload.emoji {
        grp.emoji = e;
    }
    if let Some(c) = payload.color {
        grp.color = c;
    }
    grp.updated_at = now_ts();
    if let Err(e) = save_group(&paths, &grp) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(grp).into_response()
}

pub async fn partner_groups_delete_handler(paths: RuntimePaths, group_id: String) -> Response {
    if load_group(&paths, &group_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    }
    let _ = fs::remove_dir_all(group_dir(&paths, &group_id));
    Json(json!({ "deleted": true, "group_id": group_id })).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct GroupHistoryQuery {
    #[serde(default = "default_session_key")]
    pub session_key: String,
    #[serde(default = "default_group_limit")]
    pub limit: usize,
}

fn default_group_limit() -> usize {
    200
}

pub async fn partner_groups_history_handler(
    paths: RuntimePaths,
    group_id: String,
    query: GroupHistoryQuery,
) -> Response {
    if load_group(&paths, &group_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    }
    let path = group_dir(&paths, &group_id).join("history.json");
    let events: Vec<Value> = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default()
        .into_iter()
        .filter(|e| e["session_key"].as_str().unwrap_or("default") == query.session_key)
        .take(query.limit.clamp(1, 500))
        .collect();
    Json(json!({ "group_id": group_id, "session_key": query.session_key, "events": events }))
        .into_response()
}

pub async fn partner_groups_list_sessions_handler(
    paths: RuntimePaths,
    group_id: String,
) -> Response {
    if load_group(&paths, &group_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    }
    let path = group_dir(&paths, &group_id).join("sessions.json");
    let sessions = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_else(|| {
            vec![json!({
                "session_key": "default",
                "created_at": now_ts(),
                "message_count": 0,
            })]
        });
    Json(sessions).into_response()
}

pub async fn partner_groups_create_session_handler(
    paths: RuntimePaths,
    group_id: String,
) -> Response {
    if load_group(&paths, &group_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    }
    let path = group_dir(&paths, &group_id).join("sessions.json");
    let mut sessions = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_else(|| vec![json!({ "session_key": "default", "created_at": now_ts() })]);
    let item = json!({
        "session_key": format!("gs_{}", &Uuid::new_v4().simple().to_string()[..8]),
        "created_at": now_ts(),
        "message_count": 0,
    });
    sessions.push(item.clone());
    let _ = write_json(&path, &Value::Array(sessions));
    (StatusCode::CREATED, Json(item)).into_response()
}

pub async fn partner_groups_delete_session_handler(
    paths: RuntimePaths,
    group_id: String,
    session_key: String,
) -> Response {
    if load_group(&paths, &group_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    }
    if session_key == "default" {
        return err_resp(
            StatusCode::CONFLICT,
            "Cannot delete the default group session",
        );
    }
    let path = group_dir(&paths, &group_id).join("sessions.json");
    let mut sessions = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let before = sessions.len();
    sessions.retain(|s| s["session_key"].as_str() != Some(session_key.as_str()));
    if sessions.len() == before {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group session not found");
    }
    let _ = write_json(&path, &Value::Array(sessions));
    Json(json!({ "deleted": true, "session_key": session_key })).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct WhiteboardQuery {
    #[serde(default = "default_group_limit")]
    pub limit: usize,
}

pub async fn partner_groups_whiteboard_handler(
    paths: RuntimePaths,
    group_id: String,
    query: WhiteboardQuery,
) -> Response {
    if load_group(&paths, &group_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    }
    let path = group_dir(&paths, &group_id).join("whiteboard.json");
    let pins: Vec<Value> = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default()
        .into_iter()
        .take(query.limit.clamp(1, 500))
        .collect();
    Json(json!({ "group_id": group_id, "pins": pins })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct WhiteboardPinPayload {
    pub event_id: String,
}

pub async fn partner_groups_pin_whiteboard_handler(
    paths: RuntimePaths,
    group_id: String,
    payload: WhiteboardPinPayload,
) -> Response {
    if load_group(&paths, &group_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    }
    let hist = read_json(&group_dir(&paths, &group_id).join("history.json"))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let Some(ev) = hist
        .into_iter()
        .find(|e| e["event_id"].as_str() == Some(payload.event_id.as_str()))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Group event not found");
    };
    let wb_path = group_dir(&paths, &group_id).join("whiteboard.json");
    let mut pins = read_json(&wb_path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    if pins
        .iter()
        .any(|p| p["event_id"].as_str() == Some(payload.event_id.as_str()))
    {
        return err_resp(StatusCode::CONFLICT, "Event is already pinned");
    }
    let pin = json!({
        "event_id": payload.event_id,
        "content": ev["content"],
        "sender": ev["sender"],
        "pinned_at": now_ts(),
    });
    pins.push(pin.clone());
    let _ = write_json(&wb_path, &Value::Array(pins));
    Json(pin).into_response()
}

pub async fn partner_groups_unpin_whiteboard_handler(
    paths: RuntimePaths,
    group_id: String,
    event_id: String,
) -> Response {
    if load_group(&paths, &group_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    }
    let wb_path = group_dir(&paths, &group_id).join("whiteboard.json");
    let mut pins = read_json(&wb_path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let before = pins.len();
    pins.retain(|p| p["event_id"].as_str() != Some(event_id.as_str()));
    if pins.len() == before {
        return err_resp(StatusCode::NOT_FOUND, "Whiteboard pin not found");
    }
    let _ = write_json(&wb_path, &Value::Array(pins));
    Json(json!({ "deleted": true, "event_id": event_id })).into_response()
}

pub async fn partner_groups_list_invocations_handler(
    paths: RuntimePaths,
    group_id: String,
    query: GroupHistoryQuery,
) -> Response {
    if load_group(&paths, &group_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    }
    let path = group_dir(&paths, &group_id).join("invocations.json");
    let rows: Vec<Value> = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default()
        .into_iter()
        .filter(|i| i["session_key"].as_str().unwrap_or("default") == query.session_key)
        .take(query.limit.clamp(1, 500))
        .collect();
    Json(json!({ "invocations": rows })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct CreateInvocationPayload {
    pub session_key: String,
    pub requester_partner_id: String,
    pub target_partner_id: String,
    pub question: String,
}

pub async fn partner_groups_create_invocation_handler(
    paths: RuntimePaths,
    group_id: String,
    payload: CreateInvocationPayload,
) -> Response {
    let Some(grp) = load_group(&paths, &group_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    };
    if !grp.member_ids.contains(&payload.target_partner_id) {
        return err_resp(
            StatusCode::UNPROCESSABLE_ENTITY,
            "target_partner_id is not a member of this group",
        );
    }
    let path = group_dir(&paths, &group_id).join("invocations.json");
    let mut rows = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let inv = json!({
        "id": format!("inv_{}", &Uuid::new_v4().simple().to_string()[..10]),
        "group_id": group_id,
        "session_key": payload.session_key,
        "requester_partner_id": payload.requester_partner_id,
        "target_partner_id": payload.target_partner_id,
        "question": payload.question,
        "status": "pending",
        "created_at": now_ts(),
    });
    rows.push(inv.clone());
    let _ = write_json(&path, &Value::Array(rows));
    Json(inv).into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct InvocationActionPayload {
    #[serde(default = "default_session_key")]
    pub session_key: String,
}

pub async fn partner_groups_invocation_decision_handler(
    paths: RuntimePaths,
    group_id: String,
    invocation_id: String,
    approve: bool,
    _payload: InvocationActionPayload,
) -> Response {
    if load_group(&paths, &group_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    }
    let path = group_dir(&paths, &group_id).join("invocations.json");
    let mut rows = read_json(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let Some(inv) = rows
        .iter_mut()
        .find(|i| i["id"].as_str() == Some(invocation_id.as_str()))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Invocation not found");
    };
    if inv["status"].as_str() != Some("pending") {
        return err_resp(StatusCode::CONFLICT, "Invocation already resolved");
    }
    if approve {
        let target_id = inv["target_partner_id"].as_str().unwrap_or("").to_string();
        let question = inv["question"].as_str().unwrap_or("").to_string();
        let cfg = PartnerStore::new(&paths)
            .load_config(&target_id)
            .ok()
            .flatten()
            .unwrap_or_else(|| default_partner_cfg(&target_id));
        let answer = run_partner_reply(&paths, &target_id, &cfg, &question).await;
        inv["status"] = json!("approved");
        inv["reply"] = json!(answer);
        inv["resolved_at"] = json!(now_ts());
    } else {
        inv["status"] = json!("rejected");
        inv["resolved_at"] = json!(now_ts());
    }
    let out = inv.clone();
    let _ = write_json(&path, &Value::Array(rows));
    Json(out).into_response()
}

#[derive(Debug, Deserialize)]
pub struct GroupMessagePayload {
    pub content: String,
    #[serde(default = "default_session_key")]
    pub session_key: String,
    #[serde(default)]
    pub mentions: Option<Vec<String>>,
}

pub async fn partner_groups_send_message_handler(
    paths: RuntimePaths,
    group_id: String,
    payload: GroupMessagePayload,
) -> Response {
    let Some(grp) = load_group(&paths, &group_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    };
    if payload.content.trim().is_empty() {
        return err_resp(StatusCode::UNPROCESSABLE_ENTITY, "content cannot be empty");
    }
    let targets: Vec<String> = match payload.mentions {
        Some(ref m) if !m.is_empty() => m
            .iter()
            .filter(|id| grp.member_ids.contains(id))
            .cloned()
            .collect(),
        _ => grp.member_ids.clone(),
    };
    let turn_id = format!("gt_{}", &Uuid::new_v4().simple().to_string()[..10]);
    let hist_path = group_dir(&paths, &group_id).join("history.json");
    let mut history = read_json(&hist_path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let user_event_id = format!("ev_{}", &Uuid::new_v4().simple().to_string()[..10]);
    history.push(json!({
        "event_id": user_event_id,
        "turn_id": turn_id,
        "session_key": payload.session_key,
        "sender": "user",
        "role": "user",
        "content": payload.content,
        "ts": now_ts(),
    }));

    let store = PartnerStore::new(&paths);
    let mut replies = Vec::new();
    for pid in &targets {
        let cfg = store
            .load_config(pid)
            .ok()
            .flatten()
            .unwrap_or_else(|| default_partner_cfg(pid));
        let answer = run_partner_reply(&paths, pid, &cfg, &payload.content).await;
        let ev_id = format!("ev_{}", &Uuid::new_v4().simple().to_string()[..10]);
        let ev = json!({
            "event_id": ev_id,
            "turn_id": turn_id,
            "session_key": payload.session_key,
            "sender": pid,
            "partner_id": pid,
            "role": "assistant",
            "content": answer,
            "ts": now_ts(),
        });
        history.push(ev.clone());
        replies.push(ev);
    }
    let _ = write_json(&hist_path, &Value::Array(history));

    Json(json!({
        "group_id": group_id,
        "session_key": payload.session_key,
        "turn_id": turn_id,
        "user_event_id": user_event_id,
        "replies": replies,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct GroupSeatRetryPayload {
    #[serde(default = "default_session_key")]
    pub session_key: String,
}

pub async fn partner_groups_retry_seat_handler(
    paths: RuntimePaths,
    group_id: String,
    turn_id: String,
    partner_id: String,
    payload: GroupSeatRetryPayload,
) -> Response {
    let Some(grp) = load_group(&paths, &group_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    };
    if !grp.member_ids.contains(&partner_id) {
        return err_resp(StatusCode::NOT_FOUND, "Partner is not a group member");
    }
    let hist_path = group_dir(&paths, &group_id).join("history.json");
    let mut history = read_json(&hist_path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let prompt = history
        .iter()
        .find(|e| {
            e["turn_id"].as_str() == Some(turn_id.as_str()) && e["role"].as_str() == Some("user")
        })
        .and_then(|e| e["content"].as_str())
        .unwrap_or("Please clarify your previous response.")
        .to_string();
    let cfg = PartnerStore::new(&paths)
        .load_config(&partner_id)
        .ok()
        .flatten()
        .unwrap_or_else(|| default_partner_cfg(&partner_id));
    let answer = run_partner_reply(&paths, &partner_id, &cfg, &prompt).await;
    let ev = json!({
        "event_id": format!("ev_{}", &Uuid::new_v4().simple().to_string()[..10]),
        "turn_id": turn_id,
        "session_key": payload.session_key,
        "sender": partner_id,
        "partner_id": partner_id,
        "role": "assistant",
        "retried": true,
        "content": answer,
        "ts": now_ts(),
    });
    history.push(ev.clone());
    let _ = write_json(&hist_path, &Value::Array(history));
    Json(ev).into_response()
}

#[derive(Debug, Deserialize)]
pub struct RoundSummaryPayload {
    #[serde(default = "default_session_key")]
    pub session_key: String,
    pub partner_id: String,
}

pub async fn partner_groups_round_summary_handler(
    paths: RuntimePaths,
    group_id: String,
    turn_id: String,
    payload: RoundSummaryPayload,
) -> Response {
    if load_group(&paths, &group_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Partner Group not found");
    }
    let hist_path = group_dir(&paths, &group_id).join("history.json");
    let history = read_json(&hist_path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let round_texts: Vec<String> = history
        .iter()
        .filter(|e| e["turn_id"].as_str() == Some(turn_id.as_str()))
        .map(|e| {
            format!(
                "{}: {}",
                e["sender"].as_str().unwrap_or("member"),
                e["content"].as_str().unwrap_or("")
            )
        })
        .collect();
    let prompt = format!(
        "Summarize the key conclusions from this group discussion round:\n\n{}",
        round_texts.join("\n")
    );
    let cfg = PartnerStore::new(&paths)
        .load_config(&payload.partner_id)
        .ok()
        .flatten()
        .unwrap_or_else(|| default_partner_cfg(&payload.partner_id));
    let summary = run_partner_reply(&paths, &payload.partner_id, &cfg, &prompt).await;
    Json(json!({
        "group_id": group_id,
        "session_key": payload.session_key,
        "turn_id": turn_id,
        "partner_id": payload.partner_id,
        "summary": summary,
    }))
    .into_response()
}
