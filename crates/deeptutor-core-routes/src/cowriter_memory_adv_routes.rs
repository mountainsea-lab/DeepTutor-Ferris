//! Phase 5D Co-Writer AI/Notes/Review/Threads & Memory v3 Consolidator/Snapshot handlers:
//!
//! ## Co-Writer remaining routes (21 routes, prefix `/api`):
//! - `POST /api/documents/actions/edit`
//! - `POST /api/documents/actions/edit-react`
//! - `POST /api/documents/actions/edit-react/stream` (SSE)
//! - `POST /api/documents/actions/automark`
//! - `GET  /api/documents/history`
//! - `GET  /api/documents/history/{operation_id}`
//! - `GET  /api/documents/tool-calls/{operation_id}`
//! - `GET  /api/documents/flashcards/export`
//! - `GET  /api/documents/review/due`
//! - `GET  /api/documents/{doc_id}/suggestions`
//! - `POST /api/documents/{doc_id}/suggestions`
//! - `POST /api/documents/{doc_id}/suggestions/{suggestion_id}`
//! - `GET  /api/documents/{doc_id}/backlinks`
//! - `POST /api/documents/{doc_id}/assets`
//! - `GET  /api/documents/{doc_id}/assets/{name}`
//! - `POST /api/documents/{doc_id}/clips`
//! - `GET  /api/documents/{doc_id}/flashcards/export`
//! - `POST /api/documents/{doc_id}/review`
//! - `GET  /api/documents/{doc_id}/threads`
//! - `POST /api/documents/{doc_id}/threads`
//! - `DELETE /api/documents/{doc_id}/threads/{session_id}`
//!
//! ## Memory Consolidator & Snapshot remaining routes (17 routes, prefix `/api/memory`):
//! - `POST /api/memory/runs/start`
//! - `GET  /api/memory/runs`
//! - `GET  /api/memory/runs/{run_id}`
//! - `POST /api/memory/runs/{run_id}/cancel`
//! - `POST /api/memory/runs/{run_id}/undo`
//! - `GET  /api/memory/runs/{run_id}/events` (SSE)
//! - `POST /api/memory/doc/{layer}/{key}/update` (SSE)
//! - `POST /api/memory/doc/{layer}/{key}/audit` (SSE)
//! - `POST /api/memory/doc/{layer}/{key}/dedup` (SSE)
//! - `GET  /api/memory/doc/{layer}/{key}/lines`
//! - `POST /api/memory/doc/{layer}/{key}/apply`
//! - `GET  /api/memory/settings`
//! - `PUT  /api/memory/settings`
//! - `GET  /api/memory/snapshot/{surface}`
//! - `POST /api/memory/snapshot/{surface}/refresh`
//! - `GET  /api/memory/snapshot/{surface}/changes`
//! - `DELETE /api/memory/snapshot/{surface}/changes`

use std::collections::{BTreeMap, HashSet};
use std::convert::Infallible;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::Multipart;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Json, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::RuntimePaths;
use deeptutor_rag::index::HybridRagIndex;
use deeptutor_runtime::{ChatMessage, complete_text, resolve_active_llm};
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::co_writer_routes::{CoWriterDocument, CoWriterDocumentSummary};
use crate::files_routes::guess_mime_type;
use crate::memory_routes::{L3_SLOTS, SURFACES, anchor_new_entries, new_memory_entry_id};

const MAX_ASSET_BYTES: usize = 25 * 1024 * 1024;
const MAX_DOC_CHARS: usize = 600_000;

fn err_resp(status: StatusCode, detail: impl Into<String>) -> Response {
    (status, Json(json!({ "detail": detail.into() }))).into_response()
}

fn now_unix_secs() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

fn now_iso_utc() -> String {
    let secs = now_unix_secs() as u64;
    let days = (secs / 86_400) as i64;
    let rem = secs % 86_400;
    let hh = rem / 3600;
    let mm = (rem % 3600) / 60;
    let ss = rem % 60;
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}T{hh:02}:{mm:02}:{ss:02}Z")
}

fn is_valid_doc_id(doc_id: &str) -> bool {
    let len = doc_id.len();
    (8..=32).contains(&len)
        && doc_id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn cw_root(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths.co_writer_dir_for_user(&user.id, user.is_admin())
}

fn cw_docs_root(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    cw_root(paths, user).join("documents")
}

fn cw_doc_dir(root: &Path, doc_id: &str) -> PathBuf {
    root.join(format!("doc_{doc_id}"))
}

fn load_cw_doc(root: &Path, doc_id: &str) -> Option<CoWriterDocument> {
    if !is_valid_doc_id(doc_id) {
        return None;
    }
    let raw = fs::read_to_string(cw_doc_dir(root, doc_id).join("manifest.json")).ok()?;
    serde_json::from_str(&raw).ok()
}

fn save_cw_doc(root: &Path, doc: &CoWriterDocument) -> Result<(), String> {
    let dir = cw_doc_dir(root, &doc.id);
    fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    let path = dir.join("manifest.json");
    let raw = serde_json::to_string_pretty(doc).map_err(|e| e.to_string())?;
    let tmp = path.with_extension(format!("json.tmp.{}", Uuid::new_v4().simple()));
    fs::write(&tmp, raw).map_err(|e| e.to_string())?;
    if let Err(e) = fs::rename(&tmp, &path) {
        let _ = fs::remove_file(&tmp);
        return Err(e.to_string());
    }
    Ok(())
}

fn list_cw_docs(root: &Path) -> Vec<CoWriterDocument> {
    let Ok(rd) = fs::read_dir(root) else {
        return Vec::new();
    };
    let mut docs = Vec::new();
    for entry in rd.flatten() {
        if !entry.path().is_dir() {
            continue;
        }
        let manifest = entry.path().join("manifest.json");
        if let Ok(raw) = fs::read_to_string(&manifest)
            && let Ok(doc) = serde_json::from_str::<CoWriterDocument>(&raw)
        {
            docs.push(doc);
        }
    }
    docs.sort_by(|a, b| {
        b.updated_at
            .partial_cmp(&a.updated_at)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    docs
}

fn cw_doc_summary(doc: &CoWriterDocument) -> CoWriterDocumentSummary {
    let preview: String = doc
        .content
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .take(3)
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(160)
        .collect();
    CoWriterDocumentSummary {
        id: doc.id.clone(),
        title: doc.title.clone(),
        created_at: doc.created_at,
        updated_at: doc.updated_at,
        preview,
        parent_id: doc.parent_id.clone(),
        icon: doc.icon.clone(),
        cover: doc.cover.clone(),
        pinned: doc.pinned,
        revision: doc.revision,
    }
}

fn read_json_file(path: &Path) -> Option<Value> {
    fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
}

fn write_json_file(path: &Path, val: &Value) -> Result<(), String> {
    if let Some(p) = path.parent() {
        fs::create_dir_all(p).map_err(|e| e.to_string())?;
    }
    let text = serde_json::to_string_pretty(val).map_err(|e| e.to_string())?;
    fs::write(path, text).map_err(|e| e.to_string())
}

fn strip_code_fence(text: &str) -> String {
    let cleaned = text.trim();
    if cleaned.starts_with("```") && cleaned.ends_with("```") {
        let lines: Vec<&str> = cleaned.lines().collect();
        if lines.len() >= 3 {
            return lines[1..lines.len() - 1].join("\n").trim().to_string();
        }
    }
    cleaned.to_string()
}

fn append_cw_history(root: &Path, entry: Value) {
    let path = root.join("history.json");
    let mut list = read_json_file(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    list.insert(0, entry);
    if list.len() > 200 {
        list.truncate(200);
    }
    let _ = write_json_file(&path, &Value::Array(list));
}

fn write_cw_tool_call(root: &Path, op_id: &str, tool: &str, payload: Value) {
    let dir = root.join("tool_calls");
    let _ = fs::create_dir_all(&dir);
    let path = dir.join(format!("{op_id}_{tool}.json"));
    let _ = write_json_file(&path, &payload);
}

fn deterministic_edit(text: &str, instruction: &str, action: &str, context: &str) -> String {
    let cleaned = text.trim();
    match action {
        "shorten" => {
            let sentences: Vec<&str> = cleaned
                .split(['.', '!', '?', '。', '！', '？'])
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect();
            if sentences.len() <= 1 {
                cleaned.to_string()
            } else {
                let keep = (sentences.len() / 2).max(1);
                let mut joined = sentences[..keep].join(". ");
                if !joined.ends_with(['.', '。', '!', '?']) {
                    joined.push('.');
                }
                joined
            }
        }
        "expand" => {
            let mut out = cleaned.to_string();
            if !context.trim().is_empty() {
                let snippet: String = context.trim().chars().take(280).collect();
                out.push_str("\n\n");
                out.push_str(&snippet);
            } else if !instruction.trim().is_empty() {
                out.push_str("\n\n");
                out.push_str(&format!(
                    "> Elaboration ({}): {}",
                    action,
                    instruction.trim()
                ));
            }
            out
        }
        _ => {
            // rewrite / none
            let normalized = cleaned
                .lines()
                .map(|l| l.trim_end())
                .collect::<Vec<_>>()
                .join("\n");
            if !context.trim().is_empty() && !normalized.contains(context.trim()) {
                let snippet: String = context.trim().chars().take(220).collect();
                format!("{normalized}\n\n{snippet}")
            } else {
                normalized
            }
        }
    }
}

fn deterministic_automark(text: &str) -> String {
    let mut out = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') || trimmed.contains("<mark>") {
            out.push(line.to_string());
            continue;
        }
        if let Some((lhs, rhs)) = line.split_once(':')
            && lhs.trim().len() >= 2
            && lhs.trim().len() <= 40
            && !rhs.trim().is_empty()
        {
            out.push(format!("<mark>{}</mark>:{}", lhs, rhs));
        } else if line.contains("**") {
            let mut marked = String::new();
            let mut in_bold = false;
            for part in line.split("**") {
                if in_bold && !part.is_empty() {
                    marked.push_str(&format!("<mark>**{part}**</mark>"));
                } else {
                    marked.push_str(part);
                }
                in_bold = !in_bold;
            }
            out.push(marked);
        } else {
            out.push(line.to_string());
        }
    }
    out.join("\n")
}

async fn try_llm_complete(
    paths: &RuntimePaths,
    llm_selection: Option<&Value>,
    system_prompt: &str,
    user_prompt: &str,
) -> Option<(String, String)> {
    let profile = resolve_active_llm(paths, llm_selection)?;
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(45))
        .build()
        .ok()?;
    let msgs = vec![
        ChatMessage::system(system_prompt),
        ChatMessage::user(user_prompt),
    ];
    let (content, _usage) = complete_text(&client, &profile, &msgs, CancellationToken::new())
        .await
        .ok()?;
    let cleaned = strip_code_fence(&content);
    if cleaned.is_empty() {
        None
    } else {
        Some((cleaned, profile.model))
    }
}

async fn gather_rag_context(
    paths: &RuntimePaths,
    user: &CurrentUser,
    kb_name: &str,
    query: &str,
) -> String {
    let kb_dir = paths
        .knowledge_bases_dir_for_user(&user.id, user.is_admin())
        .join(kb_name);
    if !kb_dir.is_dir() {
        return String::new();
    }
    let Ok(index) = HybridRagIndex::open_for_kb(&kb_dir) else {
        return String::new();
    };
    let client = reqwest::Client::new();
    let Ok(res) = index.search(kb_name, query, "bm25", 4, &client, None).await else {
        return String::new();
    };
    res.hits
        .into_iter()
        .map(|h| format!("[{}] {}", h.filename, h.snippet))
        .collect::<Vec<_>>()
        .join("\n")
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 1: Co-Writer AI Actions, History, Suggestions, Backlinks, Assets,
//         Clips, Flashcards, SM-2 Review, and Anchored Threads (21 routes)
// ═══════════════════════════════════════════════════════════════════════════

#[derive(Debug, Deserialize)]
pub struct CoWriterEditPayload {
    pub text: String,
    #[serde(default)]
    pub instruction: String,
    #[serde(default = "default_rewrite")]
    pub action: String,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub kb_name: Option<String>,
    #[serde(default)]
    pub llm_selection: Option<Value>,
}

fn default_rewrite() -> String {
    "rewrite".to_string()
}

pub async fn cowriter_action_edit_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CoWriterEditPayload,
) -> Response {
    if payload.text.len() > MAX_DOC_CHARS {
        return err_resp(StatusCode::BAD_REQUEST, "Text exceeds maximum length");
    }
    let action = payload.action.trim().to_ascii_lowercase();
    if !matches!(action.as_str(), "rewrite" | "shorten" | "expand") {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "action must be rewrite, shorten, or expand",
        );
    }
    let op_id = format!(
        "{}_{}",
        now_unix_secs() as u64,
        &Uuid::new_v4().simple().to_string()[..6]
    );
    let root = cw_root(&paths, &user);
    let mut context = String::new();
    if payload.source.as_deref() == Some("rag")
        && let Some(ref kb) = payload.kb_name
        && !kb.trim().is_empty()
    {
        let query = if payload.instruction.trim().is_empty() {
            payload.text.chars().take(240).collect::<String>()
        } else {
            payload.instruction.clone()
        };
        context = gather_rag_context(&paths, &user, kb.trim(), &query).await;
        write_cw_tool_call(
            &root,
            &op_id,
            "rag",
            json!({
                "operation_id": op_id,
                "tool": "rag",
                "kb_name": kb,
                "query": query,
                "result": context,
            }),
        );
    }

    let prompt = format!(
        "Action: {action}\nInstruction: {}\nReference:\n{}\n\nText:\n{}",
        payload.instruction, context, payload.text
    );
    let (edited_text, model_used) = match try_llm_complete(
        &paths,
        payload.llm_selection.as_ref(),
        "You are an expert markdown editor. Output only the edited markdown.",
        &prompt,
    )
    .await
    {
        Some((out, model)) => (out, model),
        None => (
            deterministic_edit(&payload.text, &payload.instruction, &action, &context),
            "rust-offline-editor".to_string(),
        ),
    };

    append_cw_history(
        &root,
        json!({
            "id": op_id,
            "timestamp": now_iso_utc(),
            "action": action,
            "source": payload.source,
            "kb_name": payload.kb_name,
            "input": {
                "text": payload.text,
                "instruction": payload.instruction,
            },
            "output": { "edited_text": edited_text },
            "model": model_used,
        }),
    );

    Json(json!({
        "edited_text": edited_text,
        "operation_id": op_id,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct CoWriterReactEditPayload {
    pub selected_text: String,
    #[serde(default)]
    pub instruction: String,
    #[serde(default = "default_rewrite")]
    pub mode: String,
    #[serde(default)]
    pub tools: Vec<String>,
    #[serde(default)]
    pub kb_name: Option<String>,
    #[serde(default)]
    pub llm_selection: Option<Value>,
}

async fn execute_react_edit(
    paths: &RuntimePaths,
    user: &CurrentUser,
    payload: &CoWriterReactEditPayload,
) -> Result<(String, String, Vec<String>, Vec<(String, String)>), Response> {
    let mode = payload.mode.trim().to_ascii_lowercase();
    if !matches!(mode.as_str(), "rewrite" | "shorten" | "expand" | "none") {
        return Err(err_resp(
            StatusCode::BAD_REQUEST,
            "mode must be rewrite, shorten, expand, or none",
        ));
    }
    if mode == "none" && payload.instruction.trim().is_empty() {
        return Err(err_resp(
            StatusCode::BAD_REQUEST,
            "Provide an edit instruction, or choose shorten / expand / rewrite mode.",
        ));
    }
    if payload.selected_text.trim().is_empty() {
        return Err(err_resp(
            StatusCode::BAD_REQUEST,
            "Please select a text passage first.",
        ));
    }

    let op_id = format!(
        "{}_{}",
        now_unix_secs() as u64,
        &Uuid::new_v4().simple().to_string()[..6]
    );
    let root = cw_root(paths, user);
    let mut tools_used = Vec::new();
    let mut tool_traces = Vec::new();
    let mut context_blocks = Vec::new();
    let query = if payload.instruction.trim().is_empty() {
        payload.selected_text.chars().take(300).collect::<String>()
    } else {
        payload.instruction.trim().to_string()
    };

    for tool in &payload.tools {
        if tool == "rag"
            && let Some(ref kb) = payload.kb_name
            && !kb.trim().is_empty()
        {
            let ctx = gather_rag_context(paths, user, kb.trim(), &query).await;
            write_cw_tool_call(
                &root,
                &op_id,
                "rag",
                json!({
                    "operation_id": op_id,
                    "tool": "rag",
                    "kb_name": kb,
                    "query": query,
                    "result": ctx,
                }),
            );
            if !ctx.is_empty() {
                tools_used.push("rag".to_string());
                context_blocks.push(ctx.clone());
            }
            tool_traces.push(("rag".to_string(), ctx));
        }
    }

    let combined_ctx = context_blocks.join("\n\n");
    let prompt = format!(
        "Edit mode: {mode}\nUser request: {}\nReference:\n{}\n\nSelected text:\n{}",
        payload.instruction, combined_ctx, payload.selected_text
    );
    let (edited_text, model_used) = match try_llm_complete(
        paths,
        payload.llm_selection.as_ref(),
        "You are an expert markdown editor. Output only the edited markdown snippet.",
        &prompt,
    )
    .await
    {
        Some((out, model)) => (out, model),
        None => (
            deterministic_edit(
                &payload.selected_text,
                &payload.instruction,
                &mode,
                &combined_ctx,
            ),
            "rust-offline-editor".to_string(),
        ),
    };

    append_cw_history(
        &root,
        json!({
            "id": op_id,
            "timestamp": now_iso_utc(),
            "action": "react_edit",
            "mode": mode,
            "tools": tools_used,
            "kb_name": payload.kb_name,
            "input": {
                "selected_text": payload.selected_text,
                "instruction": payload.instruction,
            },
            "output": { "edited_text": edited_text },
            "sources": [],
            "model": model_used,
        }),
    );

    Ok((edited_text, op_id, tools_used, tool_traces))
}

pub async fn cowriter_action_edit_react_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CoWriterReactEditPayload,
) -> Response {
    match execute_react_edit(&paths, &user, &payload).await {
        Ok((edited_text, operation_id, tools_used, _)) => Json(json!({
            "edited_text": edited_text,
            "operation_id": operation_id,
            "tools_used": tools_used,
        }))
        .into_response(),
        Err(resp) => resp,
    }
}

pub async fn cowriter_action_edit_react_stream_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CoWriterReactEditPayload,
) -> Response {
    let outcome = execute_react_edit(&paths, &user, &payload).await;
    match outcome {
        Err(resp) => resp,
        Ok((edited_text, operation_id, tools_used, tool_traces)) => {
            let mut events: Vec<Result<Event, Infallible>> = Vec::new();
            for (tool, trace) in tool_traces {
                let ev = json!({
                    "type": "tool_result",
                    "tool": tool,
                    "content": if trace.is_empty() { "(no result)".to_string() } else { trace },
                    "source": "co_writer_react_edit",
                    "stage": "exploring",
                });
                events.push(Ok(Event::default().event("stream").data(ev.to_string())));
            }
            let content_ev = json!({
                "type": "content",
                "content": edited_text,
                "source": "co_writer_react_edit",
                "stage": "responding",
            });
            events.push(Ok(Event::default()
                .event("stream")
                .data(content_ev.to_string())));
            let result_ev = json!({
                "edited_text": edited_text,
                "operation_id": operation_id,
                "tools_used": tools_used,
            });
            events.push(Ok(Event::default()
                .event("result")
                .data(result_ev.to_string())));

            Sse::new(futures_util::stream::iter(events))
                .keep_alive(KeepAlive::default())
                .into_response()
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct CoWriterAutoMarkPayload {
    pub text: String,
    #[serde(default)]
    pub llm_selection: Option<Value>,
}

pub async fn cowriter_action_automark_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: CoWriterAutoMarkPayload,
) -> Response {
    if payload.text.len() > MAX_DOC_CHARS {
        return err_resp(StatusCode::BAD_REQUEST, "Text exceeds maximum length");
    }
    let op_id = format!(
        "{}_{}",
        now_unix_secs() as u64,
        &Uuid::new_v4().simple().to_string()[..6]
    );
    let root = cw_root(&paths, &user);
    let (marked_text, model_used) = match try_llm_complete(
        &paths,
        payload.llm_selection.as_ref(),
        "Highlight the most important concepts in the markdown using <mark>...</mark>. Output only the marked markdown.",
        &payload.text,
    )
    .await
    {
        Some((out, model)) => (out, model),
        None => (
            deterministic_automark(&payload.text),
            "rust-offline-automark".to_string(),
        ),
    };

    append_cw_history(
        &root,
        json!({
            "id": op_id,
            "timestamp": now_iso_utc(),
            "action": "automark",
            "input": { "text": payload.text },
            "output": { "marked_text": marked_text },
            "model": model_used,
        }),
    );

    Json(json!({
        "marked_text": marked_text,
        "operation_id": op_id,
    }))
    .into_response()
}

pub async fn cowriter_list_history_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let root = cw_root(&paths, &user);
    let history = read_json_file(&root.join("history.json"))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let total = history.len();
    Json(json!({ "history": history, "total": total })).into_response()
}

pub async fn cowriter_get_history_op_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    operation_id: String,
) -> Response {
    let root = cw_root(&paths, &user);
    let history = read_json_file(&root.join("history.json"))
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    for op in history {
        if op.get("id").and_then(Value::as_str) == Some(operation_id.as_str()) {
            return Json(op).into_response();
        }
    }
    err_resp(StatusCode::NOT_FOUND, "Operation not found")
}

pub async fn cowriter_get_tool_call_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    operation_id: String,
) -> Response {
    let dir = cw_root(&paths, &user).join("tool_calls");
    if let Ok(entries) = fs::read_dir(&dir) {
        let prefix = format!("{operation_id}_");
        for ent in entries.flatten() {
            let name = ent.file_name().to_string_lossy().to_string();
            if name.starts_with(&prefix)
                && name.ends_with(".json")
                && let Some(val) = read_json_file(&ent.path())
            {
                return Json(val).into_response();
            }
        }
    }
    err_resp(StatusCode::NOT_FOUND, "Tool call not found")
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ExtractedFlashcard {
    card_id: String,
    doc_id: String,
    doc_title: String,
    front: String,
    back: String,
    tags: Vec<String>,
}

fn extract_flashcards_from_doc(doc: &CoWriterDocument) -> Vec<ExtractedFlashcard> {
    let mut cards = Vec::new();
    // 1. Block-level flashcards (`type == "flashcard"`)
    if let Some(ref blocks) = doc.blocks {
        for (idx, b) in blocks.iter().enumerate() {
            if b.get("type").and_then(Value::as_str) == Some("flashcard") {
                let props = b.get("props").and_then(Value::as_object);
                let front = props
                    .and_then(|p| p.get("front").or_else(|| p.get("question")))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_string();
                let back = props
                    .and_then(|p| p.get("back").or_else(|| p.get("answer")))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim()
                    .to_string();
                if !front.is_empty() && !back.is_empty() {
                    let cid = b
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                        .unwrap_or_else(|| format!("{}_blk_{}", doc.id, idx));
                    cards.push(ExtractedFlashcard {
                        card_id: cid,
                        doc_id: doc.id.clone(),
                        doc_title: doc.title.clone(),
                        front,
                        back,
                        tags: vec!["deeptutor".to_string()],
                    });
                }
            }
        }
    }
    // 2. Markdown inline flashcards (`Q :: A` or `Q: ... / A: ...`)
    let mut pending_q: Option<String> = None;
    for (idx, line) in doc.content.lines().enumerate() {
        let trimmed = line.trim();
        if let Some((front, back)) = trimmed.split_once("::") {
            let f = front.trim().trim_start_matches("- ").trim();
            let b = back.trim();
            if !f.is_empty() && !b.is_empty() {
                cards.push(ExtractedFlashcard {
                    card_id: format!("{}_ln_{}", doc.id, idx + 1),
                    doc_id: doc.id.clone(),
                    doc_title: doc.title.clone(),
                    front: f.to_string(),
                    back: b.to_string(),
                    tags: vec!["deeptutor".to_string()],
                });
            }
            pending_q = None;
        } else if let Some(q) = trimmed
            .strip_prefix("Q:")
            .or_else(|| trimmed.strip_prefix("Q："))
        {
            pending_q = Some(q.trim().to_string());
        } else if let Some(a) = trimmed
            .strip_prefix("A:")
            .or_else(|| trimmed.strip_prefix("A："))
            && let Some(q) = pending_q.take()
            && !q.is_empty()
            && !a.trim().is_empty()
        {
            cards.push(ExtractedFlashcard {
                card_id: format!("{}_qa_{}", doc.id, idx + 1),
                doc_id: doc.id.clone(),
                doc_title: doc.title.clone(),
                front: q,
                back: a.trim().to_string(),
                tags: vec!["deeptutor".to_string()],
            });
        }
    }
    cards
}

fn render_anki_tsv(cards: &[ExtractedFlashcard]) -> String {
    let mut lines = vec![
        "#separator:tab".to_string(),
        "#html:false".to_string(),
        "#tags column:3".to_string(),
    ];
    for c in cards {
        let f = c.front.replace(['\t', '\n', '\r'], " ");
        let b = c.back.replace(['\t', '\n', '\r'], " ");
        let tags = c.tags.join(" ");
        lines.push(format!("{f}\t{b}\t{tags}"));
    }
    lines.join("\n") + "\n"
}

fn anki_text_response(body: String, filename: &str) -> Response {
    let safe_ascii: String = filename
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
        .collect();
    let ascii = if safe_ascii.ends_with(".txt") {
        safe_ascii
    } else if safe_ascii.is_empty() {
        "flashcards.txt".to_string()
    } else {
        format!("{safe_ascii}.txt")
    };
    let mut resp = Response::new(Body::from(body.into_bytes()));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    if let Ok(cd) = HeaderValue::from_str(&format!("attachment; filename=\"{ascii}\"")) {
        resp.headers_mut().insert(header::CONTENT_DISPOSITION, cd);
    }
    resp
}

pub async fn cowriter_export_all_flashcards_handler(
    paths: RuntimePaths,
    user: CurrentUser,
) -> Response {
    let root = cw_docs_root(&paths, &user);
    let mut all_cards = Vec::new();
    for doc in list_cw_docs(&root) {
        all_cards.extend(extract_flashcards_from_doc(&doc));
    }
    if all_cards.is_empty() {
        return err_resp(StatusCode::NOT_FOUND, "No flashcards to export");
    }
    anki_text_response(render_anki_tsv(&all_cards), "deeptutor-flashcards.txt")
}

pub async fn cowriter_export_doc_flashcards_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
) -> Response {
    let root = cw_docs_root(&paths, &user);
    let Some(doc) = load_cw_doc(&root, &doc_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Document not found");
    };
    let cards = extract_flashcards_from_doc(&doc);
    if cards.is_empty() {
        return err_resp(
            StatusCode::NOT_FOUND,
            "This note has no flashcards to export",
        );
    }
    let fname = if doc.title.trim().is_empty() {
        "flashcards.txt".to_string()
    } else {
        format!("{}.txt", doc.title.trim())
    };
    anki_text_response(render_anki_tsv(&cards), &fname)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct CardReviewState {
    repetitions: u32,
    interval_days: f64,
    ease_factor: f64,
    due_at: f64,
    last_reviewed_at: f64,
}

fn load_review_map(doc_dir: &Path) -> BTreeMap<String, CardReviewState> {
    fs::read_to_string(doc_dir.join("review_state.json"))
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

pub async fn cowriter_due_review_cards_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let root = cw_docs_root(&paths, &user);
    let now = now_unix_secs();
    let mut due = Vec::new();
    for doc in list_cw_docs(&root) {
        let state_map = load_review_map(&cw_doc_dir(&root, &doc.id));
        for card in extract_flashcards_from_doc(&doc) {
            let st = state_map.get(&card.card_id);
            let is_due = st.map(|s| s.due_at <= now).unwrap_or(true);
            if is_due {
                due.push(json!({
                    "card_id": card.card_id,
                    "doc_id": card.doc_id,
                    "doc_title": card.doc_title,
                    "front": card.front,
                    "back": card.back,
                    "repetitions": st.map(|s| s.repetitions).unwrap_or(0),
                    "interval_days": st.map(|s| s.interval_days).unwrap_or(0.0),
                    "due_at": st.map(|s| s.due_at).unwrap_or(now),
                }));
            }
        }
    }
    Json(json!({ "cards": due })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct CoWriterReviewPayload {
    pub card_id: String,
    pub remembered: bool,
}

pub async fn cowriter_grade_card_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
    payload: CoWriterReviewPayload,
) -> Response {
    if payload.card_id.trim().is_empty() {
        return err_resp(StatusCode::BAD_REQUEST, "card_id is required");
    }
    let root = cw_docs_root(&paths, &user);
    if load_cw_doc(&root, &doc_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Document not found");
    }
    let dir = cw_doc_dir(&root, &doc_id);
    let mut map = load_review_map(&dir);
    let now = now_unix_secs();
    let prev = map
        .get(&payload.card_id)
        .cloned()
        .unwrap_or(CardReviewState {
            repetitions: 0,
            interval_days: 0.0,
            ease_factor: 2.5,
            due_at: now,
            last_reviewed_at: 0.0,
        });
    let next = if payload.remembered {
        let reps = prev.repetitions + 1;
        let ef = (prev.ease_factor + 0.1).min(3.0);
        let interval = match reps {
            1 => 1.0,
            2 => 6.0,
            _ => (prev.interval_days * ef).round().max(1.0),
        };
        CardReviewState {
            repetitions: reps,
            interval_days: interval,
            ease_factor: ef,
            due_at: now + interval * 86_400.0,
            last_reviewed_at: now,
        }
    } else {
        CardReviewState {
            repetitions: 0,
            interval_days: 0.0,
            ease_factor: (prev.ease_factor - 0.2).max(1.3),
            due_at: now + 600.0,
            last_reviewed_at: now,
        }
    };
    map.insert(payload.card_id.clone(), next.clone());
    let _ = fs::write(
        dir.join("review_state.json"),
        serde_json::to_string_pretty(&map).unwrap_or_else(|_| "{}".to_string()),
    );
    Json(json!({
        "doc_id": doc_id,
        "card_id": payload.card_id,
        "remembered": payload.remembered,
        "repetitions": next.repetitions,
        "interval_days": next.interval_days,
        "ease_factor": next.ease_factor,
        "due_at": next.due_at,
    }))
    .into_response()
}

pub async fn cowriter_list_suggestions_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
) -> Response {
    let root = cw_docs_root(&paths, &user);
    if load_cw_doc(&root, &doc_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Page not found");
    }
    let path = cw_doc_dir(&root, &doc_id).join("suggestions.json");
    let suggestions = read_json_file(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    Json(json!({ "suggestions": suggestions })).into_response()
}

#[derive(Debug, Deserialize)]
pub struct CreateSuggestionPayload {
    #[serde(default = "default_insert_op")]
    pub operation: String,
    #[serde(default)]
    pub block_id: String,
    #[serde(default)]
    pub markdown: String,
    #[serde(default)]
    pub explanation: String,
    #[serde(default)]
    pub blocks: Option<Vec<Value>>,
    #[serde(default)]
    pub expected_original: Option<Value>,
    #[serde(default)]
    pub source_turn_id: String,
}

fn default_insert_op() -> String {
    "insert".to_string()
}

pub async fn cowriter_create_suggestion_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
    payload: CreateSuggestionPayload,
) -> Response {
    let root = cw_docs_root(&paths, &user);
    if load_cw_doc(&root, &doc_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Page not found");
    }
    let dir = cw_doc_dir(&root, &doc_id);
    let path = dir.join("suggestions.json");
    let mut list = read_json_file(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let suggestion_id = format!("sug_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let item = json!({
        "id": suggestion_id,
        "doc_id": doc_id,
        "status": "pending",
        "operation": payload.operation,
        "block_id": payload.block_id,
        "markdown": payload.markdown,
        "explanation": payload.explanation,
        "blocks": payload.blocks,
        "expected_original": payload.expected_original,
        "source_turn_id": payload.source_turn_id,
        "created_at": now_unix_secs(),
    });
    list.push(item.clone());
    if let Err(e) = write_json_file(&path, &Value::Array(list)) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(item).into_response()
}

#[derive(Debug, Deserialize)]
pub struct ReviewSuggestionPayload {
    pub accept: bool,
    #[serde(default)]
    pub blocks: Option<Vec<Value>>,
}

pub async fn cowriter_review_suggestion_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
    suggestion_id: String,
    payload: ReviewSuggestionPayload,
) -> Response {
    let root = cw_docs_root(&paths, &user);
    let Some(mut doc) = load_cw_doc(&root, &doc_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Page not found");
    };
    let dir = cw_doc_dir(&root, &doc_id);
    let path = dir.join("suggestions.json");
    let mut list = read_json_file(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();

    let Some(target) = list
        .iter_mut()
        .find(|s| s.get("id").and_then(Value::as_str) == Some(suggestion_id.as_str()))
    else {
        return err_resp(StatusCode::NOT_FOUND, "Suggestion not found");
    };

    if payload.accept {
        target["status"] = json!("accepted");
        let md = target
            .get("markdown")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let op = target
            .get("operation")
            .and_then(Value::as_str)
            .unwrap_or("insert");
        if let Some(new_blocks) = payload.blocks {
            doc.blocks = Some(new_blocks);
        }
        if !md.is_empty() {
            if op == "replace" || doc.content.trim().is_empty() {
                doc.content = md;
            } else {
                doc.content.push_str("\n\n");
                doc.content.push_str(&md);
            }
        }
        if !doc.applied_suggestion_ids.contains(&suggestion_id) {
            doc.applied_suggestion_ids.push(suggestion_id);
        }
        doc.revision += 1;
        doc.updated_at = now_unix_secs();
        if let Err(e) = save_cw_doc(&root, &doc) {
            return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
        }
    } else {
        target["status"] = json!("rejected");
    }

    let _ = write_json_file(&path, &Value::Array(list));
    Json(doc).into_response()
}

pub async fn cowriter_backlinks_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
) -> Response {
    if !is_valid_doc_id(&doc_id) {
        return err_resp(StatusCode::NOT_FOUND, "Document not found");
    }
    let root = cw_docs_root(&paths, &user);
    let target_title = load_cw_doc(&root, &doc_id)
        .map(|d| d.title)
        .unwrap_or_default();
    let needle_route = format!("/co-writer/{doc_id}");
    let needle_wiki_id = format!("[[{doc_id}]]");
    let needle_wiki_title = if target_title.trim().is_empty() {
        String::new()
    } else {
        format!("[[{}]]", target_title.trim())
    };

    let pages: Vec<CoWriterDocumentSummary> = list_cw_docs(&root)
        .into_iter()
        .filter(|d| {
            d.id != doc_id
                && (d.content.contains(&needle_route)
                    || d.content.contains(&needle_wiki_id)
                    || (!needle_wiki_title.is_empty() && d.content.contains(&needle_wiki_title)))
        })
        .map(|d| cw_doc_summary(&d))
        .collect();

    Json(json!({ "pages": pages })).into_response()
}

pub async fn cowriter_upload_asset_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
    mut multipart: Multipart,
) -> Response {
    let root = cw_docs_root(&paths, &user);
    if load_cw_doc(&root, &doc_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Page not found");
    }

    if let Ok(Some(field)) = multipart.next_field().await {
        let ct = field.content_type().unwrap_or("").to_ascii_lowercase();
        let fname = field.file_name().unwrap_or("").to_ascii_lowercase();
        let ext = match ct.as_str() {
            "image/png" => Some(".png"),
            "image/jpeg" | "image/jpg" => Some(".jpg"),
            "image/webp" => Some(".webp"),
            "image/gif" => Some(".gif"),
            "audio/mpeg" => Some(".mp3"),
            "audio/wav" => Some(".wav"),
            "video/mp4" => Some(".mp4"),
            "application/pdf" => Some(".pdf"),
            _ => {
                if fname.ends_with(".png") {
                    Some(".png")
                } else if fname.ends_with(".jpg") || fname.ends_with(".jpeg") {
                    Some(".jpg")
                } else if fname.ends_with(".webp") {
                    Some(".webp")
                } else if fname.ends_with(".gif") {
                    Some(".gif")
                } else if fname.ends_with(".mp3") {
                    Some(".mp3")
                } else if fname.ends_with(".wav") {
                    Some(".wav")
                } else if fname.ends_with(".mp4") {
                    Some(".mp4")
                } else if fname.ends_with(".pdf") {
                    Some(".pdf")
                } else {
                    None
                }
            }
        };
        let Some(suffix) = ext else {
            return err_resp(StatusCode::BAD_REQUEST, "Unsupported attachment type");
        };
        let Ok(bytes) = field.bytes().await else {
            return err_resp(StatusCode::BAD_REQUEST, "Failed to read attachment bytes");
        };
        if bytes.is_empty() || bytes.len() > MAX_ASSET_BYTES {
            return err_resp(
                StatusCode::BAD_REQUEST,
                "Attachments must be between 1 byte and 25 MB",
            );
        }
        let assets_dir = cw_doc_dir(&root, &doc_id).join("assets");
        if let Err(e) = fs::create_dir_all(&assets_dir) {
            return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
        let name = format!("{}{}", Uuid::new_v4().simple(), suffix);
        if let Err(e) = fs::write(assets_dir.join(&name), &bytes) {
            return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
        }
        return Json(json!({
            "url": format!("/api/documents/{doc_id}/assets/{name}"),
            "name": name,
        }))
        .into_response();
    }

    err_resp(StatusCode::BAD_REQUEST, "No file uploaded")
}

pub async fn cowriter_get_asset_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
    name: String,
) -> Response {
    if !is_valid_doc_id(&doc_id) {
        return err_resp(StatusCode::NOT_FOUND, "Document not found");
    }
    let valid_asset = Regex::new(r"^[0-9a-f]{32}\.(png|jpg|webp|gif|mp3|wav|mp4|pdf)$")
        .map(|re| re.is_match(&name))
        .unwrap_or(false);
    if !valid_asset {
        return err_resp(StatusCode::NOT_FOUND, "Attachment not found");
    }
    let path = cw_doc_dir(&cw_docs_root(&paths, &user), &doc_id)
        .join("assets")
        .join(&name);
    let Ok(bytes) = fs::read(&path) else {
        return err_resp(StatusCode::NOT_FOUND, "Attachment not found");
    };
    let mime = guess_mime_type(&name);
    let mut resp = Response::new(Body::from(bytes));
    if let Ok(ct) = HeaderValue::from_str(mime) {
        resp.headers_mut().insert(header::CONTENT_TYPE, ct);
    }
    resp.headers_mut().insert(
        header::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    resp
}

#[derive(Debug, Deserialize)]
pub struct AppendClipPayload {
    #[serde(default)]
    pub title: String,
    pub markdown: String,
    #[serde(default)]
    pub source_url: String,
    #[serde(default)]
    pub source_id: String,
    #[serde(default)]
    pub favorite_type: String,
    #[serde(default)]
    pub summary: String,
    #[serde(default)]
    pub favorite_metadata: Map<String, Value>,
}

fn is_safe_clip_url(url: &str) -> bool {
    let trimmed = url.trim();
    if trimmed.is_empty() {
        return true;
    }
    let lower = trimmed.to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://") || lower.starts_with('/')
}

pub async fn cowriter_append_clip_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
    payload: AppendClipPayload,
) -> Response {
    if !is_safe_clip_url(&payload.source_url) {
        return err_resp(StatusCode::BAD_REQUEST, "Unsupported source URL");
    }
    let root = cw_docs_root(&paths, &user);
    let Some(mut doc) = load_cw_doc(&root, &doc_id) else {
        return err_resp(StatusCode::NOT_FOUND, "Page not found");
    };
    let clip_md = if payload.source_url.trim().is_empty() {
        format!("\n\n## {}\n\n{}", payload.title.trim(), payload.markdown)
    } else {
        format!(
            "\n\n## {}\n\n{}\n\n[Source]({})",
            payload.title.trim(),
            payload.markdown,
            payload.source_url.trim()
        )
    };
    if let Some(ref mut blocks) = doc.blocks {
        blocks.push(json!({
            "id": Uuid::new_v4().simple().to_string(),
            "type": "clip",
            "props": {
                "title": payload.title,
                "markdown": payload.markdown,
                "sourceUrl": payload.source_url,
                "sourceId": payload.source_id,
                "favoriteType": payload.favorite_type,
                "summary": payload.summary,
                "metadata": Value::Object(payload.favorite_metadata).to_string(),
                "expanded": false,
            },
            "children": [],
        }));
    }
    doc.content.push_str(&clip_md);
    doc.revision += 1;
    doc.updated_at = now_unix_secs();
    if let Err(e) = save_cw_doc(&root, &doc) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(doc).into_response()
}

#[derive(Debug, Deserialize)]
pub struct AnchorThreadPayload {
    pub session_id: String,
    pub block_id: String,
    #[serde(default)]
    pub quote: String,
    #[serde(default = "default_thread_origin")]
    pub origin: String,
}

fn default_thread_origin() -> String {
    "ask".to_string()
}

pub async fn cowriter_list_threads_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
) -> Response {
    let root = cw_docs_root(&paths, &user);
    if load_cw_doc(&root, &doc_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Page not found");
    }
    let path = cw_doc_dir(&root, &doc_id).join("threads.json");
    let threads = read_json_file(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    Json(json!({ "threads": threads })).into_response()
}

pub async fn cowriter_anchor_thread_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
    payload: AnchorThreadPayload,
) -> Response {
    if payload.session_id.trim().is_empty() || payload.block_id.trim().is_empty() {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "session_id and block_id are required",
        );
    }
    let root = cw_docs_root(&paths, &user);
    if load_cw_doc(&root, &doc_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Page not found");
    }
    let path = cw_doc_dir(&root, &doc_id).join("threads.json");
    let mut list = read_json_file(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let now = now_unix_secs();
    let row = json!({
        "session_id": payload.session_id,
        "block_id": payload.block_id,
        "quote": payload.quote,
        "origin": payload.origin,
        "title": "",
        "status": "idle",
        "created_at": now,
        "updated_at": now,
        "message_count": 0,
        "last_message": "",
    });
    list.retain(|t| {
        t.get("session_id").and_then(Value::as_str) != Some(payload.session_id.as_str())
    });
    list.push(row.clone());
    if let Err(e) = write_json_file(&path, &Value::Array(list)) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(row).into_response()
}

pub async fn cowriter_delete_thread_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    doc_id: String,
    session_id: String,
) -> Response {
    let root = cw_docs_root(&paths, &user);
    if load_cw_doc(&root, &doc_id).is_none() {
        return err_resp(StatusCode::NOT_FOUND, "Page not found");
    }
    let path = cw_doc_dir(&root, &doc_id).join("threads.json");
    let mut list = read_json_file(&path)
        .and_then(|v| v.as_array().cloned())
        .unwrap_or_default();
    let before = list.len();
    list.retain(|t| t.get("session_id").and_then(Value::as_str) != Some(session_id.as_str()));
    if list.len() == before {
        return err_resp(StatusCode::NOT_FOUND, "Conversation not found");
    }
    let _ = write_json_file(&path, &Value::Array(list));
    Json(json!({ "deleted": true })).into_response()
}

// ═══════════════════════════════════════════════════════════════════════════
// PART 2: Memory v3 Consolidator Runs, Lines/Apply, Settings, & Snapshots
//         (17 routes under `/api/memory`)
// ═══════════════════════════════════════════════════════════════════════════

fn validate_mem_layer_key(
    layer: &str,
    key: &str,
) -> Result<(&'static str, &'static str), Response> {
    match layer {
        "L2" => SURFACES
            .iter()
            .find(|&&s| s == key)
            .map(|&s| ("L2", s))
            .ok_or_else(|| err_resp(StatusCode::NOT_FOUND, format!("unknown surface {key:?}"))),
        "L3" => L3_SLOTS
            .iter()
            .find(|&&s| s == key)
            .map(|&s| ("L3", s))
            .ok_or_else(|| err_resp(StatusCode::NOT_FOUND, format!("unknown L3 slot {key:?}"))),
        _ => Err(err_resp(StatusCode::BAD_REQUEST, "layer must be L2 or L3")),
    }
}

fn validate_mem_surface(surface: &str) -> Result<&'static str, Response> {
    SURFACES
        .iter()
        .find(|&&s| s == surface)
        .copied()
        .ok_or_else(|| {
            err_resp(
                StatusCode::NOT_FOUND,
                format!("unknown surface {surface:?}"),
            )
        })
}

fn mem_doc_path(mem_root: &Path, layer: &str, key: &str) -> PathBuf {
    mem_root.join(layer).join(format!("{key}.md"))
}

fn mem_runs_dir(mem_root: &Path) -> PathBuf {
    mem_root.join(".runs")
}

fn default_mem_title(layer: &str, key: &str) -> String {
    if layer == "L2" {
        return format!("{key} memory");
    }
    match key {
        "recent" => "Recent summary".to_string(),
        "profile" => "User profile".to_string(),
        "scope" => "Knowledge scope".to_string(),
        "preferences" => "Preferences".to_string(),
        _ => format!("{key} memory"),
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MemoryRunEvent {
    seq: usize,
    ts: f64,
    payload: Map<String, Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MemoryRunRecord {
    run_id: String,
    layer: String,
    key: String,
    mode: String,
    status: String,
    active: bool,
    language: String,
    started_at: f64,
    finished_at: Option<f64>,
    events: Vec<MemoryRunEvent>,
    undo_stack: Vec<String>,
}

impl MemoryRunRecord {
    fn to_api_json(&self) -> Value {
        json!({
            "run_id": self.run_id,
            "id": self.run_id,
            "layer": self.layer,
            "key": self.key,
            "mode": self.mode,
            "status": self.status,
            "active": self.active,
            "language": self.language,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "event_count": self.events.len(),
            "undo_count": self.undo_stack.len(),
        })
    }
}

fn save_run(mem_root: &Path, rec: &MemoryRunRecord) {
    let dir = mem_runs_dir(mem_root);
    let _ = fs::create_dir_all(&dir);
    let _ = fs::write(
        dir.join(format!("{}.json", rec.run_id)),
        serde_json::to_string_pretty(rec).unwrap_or_else(|_| "{}".to_string()),
    );
}

fn load_run(mem_root: &Path, run_id: &str) -> Option<MemoryRunRecord> {
    if run_id.contains('/') || run_id.contains('\\') || run_id.contains("..") {
        return None;
    }
    let raw = fs::read_to_string(mem_runs_dir(mem_root).join(format!("{run_id}.json"))).ok()?;
    serde_json::from_str(&raw).ok()
}

fn list_all_runs(mem_root: &Path) -> Vec<MemoryRunRecord> {
    let Ok(rd) = fs::read_dir(mem_runs_dir(mem_root)) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for ent in rd.flatten() {
        if ent.path().extension().and_then(|e| e.to_str()) == Some("json")
            && let Ok(raw) = fs::read_to_string(ent.path())
            && let Ok(rec) = serde_json::from_str::<MemoryRunRecord>(&raw)
        {
            out.push(rec);
        }
    }
    out.sort_by(|a, b| {
        b.started_at
            .partial_cmp(&a.started_at)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    out
}

fn push_run_event(rec: &mut MemoryRunRecord, stage: &str, message: &str, extra: Value) {
    let mut map = Map::new();
    map.insert("stage".to_string(), json!(stage));
    map.insert("message".to_string(), json!(message));
    if let Some(obj) = extra.as_object() {
        for (k, v) in obj {
            map.insert(k.clone(), v.clone());
        }
    }
    rec.events.push(MemoryRunEvent {
        seq: rec.events.len(),
        ts: now_unix_secs(),
        payload: map,
    });
}

fn strip_entry_anchor(line: &str) -> String {
    if let Some(idx) = line.find("<!--m_") {
        line[..idx].trim().to_string()
    } else {
        line.trim().to_string()
    }
}

async fn execute_memory_run(
    paths: &RuntimePaths,
    mem_root: &Path,
    layer: &str,
    key: &str,
    mode: &str,
    language: &str,
    llm_selection: Option<&Value>,
) -> MemoryRunRecord {
    let run_id = format!("run_{}", &Uuid::new_v4().simple().to_string()[..12]);
    let now = now_unix_secs();
    let mut rec = MemoryRunRecord {
        run_id,
        layer: layer.to_string(),
        key: key.to_string(),
        mode: mode.to_string(),
        status: "running".to_string(),
        active: true,
        language: language.to_string(),
        started_at: now,
        finished_at: None,
        events: Vec::new(),
        undo_stack: Vec::new(),
    };
    push_run_event(
        &mut rec,
        "start",
        &format!("Started {mode} run for {layer}/{key}"),
        json!({ "layer": layer, "key": key, "mode": mode }),
    );

    let doc_file = mem_doc_path(mem_root, layer, key);
    let before = fs::read_to_string(&doc_file).unwrap_or_default();

    match mode {
        "dedup" => {
            let mut seen = HashSet::new();
            let mut kept = Vec::new();
            let mut removed = 0usize;
            for line in before.lines() {
                let trimmed = line.trim_start();
                if trimmed.starts_with("- ") {
                    let norm = strip_entry_anchor(trimmed).to_ascii_lowercase();
                    if !seen.insert(norm) {
                        removed += 1;
                        continue;
                    }
                }
                kept.push(line);
            }
            if removed > 0 {
                rec.undo_stack.push(before.clone());
                let next = anchor_new_entries(&kept.join("\n"));
                if let Some(p) = doc_file.parent() {
                    let _ = fs::create_dir_all(p);
                }
                let _ = fs::write(&doc_file, next);
            }
            push_run_event(
                &mut rec,
                "dedup_result",
                &format!("Removed {removed} duplicate entries"),
                json!({ "removed": removed }),
            );
        }
        "audit" => {
            let mut unanchored = 0usize;
            let mut total_bullets = 0usize;
            for line in before.lines() {
                if line.trim_start().starts_with("- ") {
                    total_bullets += 1;
                    if !line.contains("<!--m_") {
                        unanchored += 1;
                    }
                }
            }
            push_run_event(
                &mut rec,
                "audit_result",
                &format!("Audited {total_bullets} entries ({unanchored} unanchored)"),
                json!({ "total_entries": total_bullets, "unanchored": unanchored }),
            );
        }
        "merge" => {
            if !before.trim().is_empty() {
                let next = anchor_new_entries(&before);
                if next != before {
                    rec.undo_stack.push(before.clone());
                    if let Some(p) = doc_file.parent() {
                        let _ = fs::create_dir_all(p);
                    }
                    let _ = fs::write(&doc_file, next);
                }
            }
            push_run_event(
                &mut rec,
                "merge_result",
                "Merged and normalized memory sections",
                json!({ "normalized": true }),
            );
        }
        _ => {
            // "update": collect recent L1 traces for L2 or L2 highlights for L3
            let mut new_bullets = Vec::new();
            if layer == "L2" {
                let trace_dir = mem_root.join("L1").join(key);
                if let Ok(entries) = fs::read_dir(&trace_dir) {
                    for ent in entries.flatten() {
                        if ent.path().extension().and_then(|e| e.to_str()) == Some("jsonl")
                            && let Ok(raw) = fs::read_to_string(ent.path())
                        {
                            for line in raw.lines().take(10) {
                                if let Ok(v) = serde_json::from_str::<Value>(line)
                                    && let Some(summary) = v
                                        .get("summary")
                                        .or_else(|| v.get("content"))
                                        .or_else(|| v.get("message"))
                                        .and_then(Value::as_str)
                                    && !summary.trim().is_empty()
                                {
                                    let s = summary.trim().chars().take(180).collect::<String>();
                                    if !before.contains(&s) {
                                        new_bullets.push(format!("- {s}"));
                                    }
                                }
                            }
                        }
                    }
                }
            }
            if !new_bullets.is_empty() {
                rec.undo_stack.push(before.clone());
                let mut next = if before.trim().is_empty() {
                    format!(
                        "# {}\n\n## Consolidated Notes\n",
                        default_mem_title(layer, key)
                    )
                } else {
                    before.clone()
                };
                if !next.ends_with('\n') {
                    next.push('\n');
                }
                if !next.contains("## ") {
                    next.push_str("\n## Consolidated Notes\n");
                }
                for b in &new_bullets {
                    next.push_str(b);
                    next.push('\n');
                }
                let anchored = anchor_new_entries(&next);
                if let Some(p) = doc_file.parent() {
                    let _ = fs::create_dir_all(p);
                }
                let _ = fs::write(&doc_file, anchored);
            }
            // Phase 6B: Optional LLM-assisted consolidation synthesis when an active LLM is configured.
            let mut llm_proposal: Option<String> = None;
            if let Some(profile) = resolve_active_llm(paths, llm_selection)
                && !profile.base_url.trim().is_empty()
                && !profile.model.trim().is_empty()
            {
                let prompt = format!(
                    "Consolidate this {layer}/{key} memory document (mode={mode}, language={language}). \
                     Return 1-3 concise markdown bullet points summarizing durable learner insights:\n\n{}",
                    before.chars().take(4000).collect::<String>()
                );
                let client = reqwest::Client::builder()
                    .timeout(std::time::Duration::from_secs(15))
                    .build()
                    .unwrap_or_default();
                let cancel = CancellationToken::new();
                if let Ok((text, _usage)) = complete_text(
                    &client,
                    &profile,
                    &[
                        ChatMessage::system(
                            "You are DeepTutor's Memory Consolidator. Produce concise markdown bullet points.",
                        ),
                        ChatMessage::user(prompt),
                    ],
                    cancel,
                )
                .await
                    && !text.trim().is_empty()
                {
                    llm_proposal = Some(text.trim().to_string());
                }
            }
            push_run_event(
                &mut rec,
                "update_result",
                &format!("Consolidated {} new items", new_bullets.len()),
                json!({
                    "added": new_bullets.len(),
                    "llm_assisted": llm_proposal.is_some(),
                    "llm_proposal": llm_proposal,
                }),
            );
        }
    }

    rec.status = "completed".to_string();
    rec.active = false;
    rec.finished_at = Some(now_unix_secs());
    let undo_count = rec.undo_stack.len();
    push_run_event(
        &mut rec,
        "done",
        "Run completed",
        json!({ "status": "completed", "undo_count": undo_count }),
    );
    save_run(mem_root, &rec);
    rec
}

#[derive(Debug, Deserialize)]
pub struct MemoryRunStartPayload {
    pub layer: String,
    pub key: String,
    pub mode: String,
    #[serde(default = "default_en")]
    pub language: String,
    #[serde(default)]
    pub budget: Option<usize>,
    #[serde(default)]
    pub iterations: Option<usize>,
    #[serde(default)]
    pub llm_selection: Option<Value>,
}

fn default_en() -> String {
    "en".to_string()
}

pub async fn memory_start_run_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: MemoryRunStartPayload,
) -> Response {
    let (lyr, key) = match validate_mem_layer_key(&payload.layer, &payload.key) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if !matches!(
        payload.mode.as_str(),
        "update" | "audit" | "dedup" | "merge"
    ) {
        return err_resp(
            StatusCode::BAD_REQUEST,
            format!("unknown mode {:?}", payload.mode),
        );
    }
    if lyr == "L3" && key == "preferences" && !matches!(payload.mode.as_str(), "dedup" | "merge") {
        return err_resp(
            StatusCode::METHOD_NOT_ALLOWED,
            "preferences is written by the write_memory tool, not consolidated",
        );
    }
    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let rec = execute_memory_run(
        &paths,
        &mem_root,
        lyr,
        key,
        &payload.mode,
        &payload.language,
        payload.llm_selection.as_ref(),
    )
    .await;
    Json(rec.to_api_json()).into_response()
}

#[derive(Debug, Deserialize)]
pub struct ListRunsQuery {
    #[serde(default)]
    pub layer: Option<String>,
    #[serde(default)]
    pub key: Option<String>,
}

pub async fn memory_list_runs_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    query: ListRunsQuery,
) -> Response {
    if let Some(ref l) = query.layer {
        if !matches!(l.as_str(), "L2" | "L3") {
            return err_resp(StatusCode::BAD_REQUEST, "layer must be L2 or L3");
        }
        if let Some(ref k) = query.key
            && let Err(resp) = validate_mem_layer_key(l, k)
        {
            return resp;
        }
    }
    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let runs: Vec<Value> = list_all_runs(&mem_root)
        .into_iter()
        .filter(|r| query.layer.as_deref().is_none_or(|l| r.layer == l))
        .filter(|r| query.key.as_deref().is_none_or(|k| r.key == k))
        .map(|r| r.to_api_json())
        .collect();
    Json(json!({ "runs": runs })).into_response()
}

pub async fn memory_get_run_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    run_id: String,
) -> Response {
    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let Some(rec) = load_run(&mem_root, &run_id) else {
        return err_resp(StatusCode::NOT_FOUND, "unknown run_id");
    };
    Json(rec.to_api_json()).into_response()
}

pub async fn memory_cancel_run_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    run_id: String,
) -> Response {
    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let Some(mut rec) = load_run(&mem_root, &run_id) else {
        return err_resp(StatusCode::NOT_FOUND, "unknown run_id");
    };
    if !rec.active {
        return err_resp(StatusCode::CONFLICT, "not active");
    }
    rec.active = false;
    rec.status = "cancelled".to_string();
    rec.finished_at = Some(now_unix_secs());
    save_run(&mem_root, &rec);
    Json(json!({ "run_id": run_id, "cancelled": true })).into_response()
}

pub async fn memory_undo_run_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    run_id: String,
) -> Response {
    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let Some(mut rec) = load_run(&mem_root, &run_id) else {
        return err_resp(StatusCode::NOT_FOUND, "unknown run_id");
    };
    if rec.active {
        return err_resp(StatusCode::CONFLICT, "run is still active");
    }
    let Some(prev_content) = rec.undo_stack.pop() else {
        return err_resp(StatusCode::CONFLICT, "nothing to undo");
    };
    let doc_file = mem_doc_path(&mem_root, &rec.layer, &rec.key);
    if let Some(p) = doc_file.parent() {
        let _ = fs::create_dir_all(p);
    }
    if let Err(e) = fs::write(&doc_file, prev_content) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }
    push_run_event(
        &mut rec,
        "undo",
        "Restored previous document state",
        json!({ "undone": true }),
    );
    save_run(&mem_root, &rec);
    let last_ev = rec.events.last().cloned();
    let mut ev_obj = Map::new();
    if let Some(ev) = last_ev {
        ev_obj.insert("seq".to_string(), json!(ev.seq));
        ev_obj.insert("ts".to_string(), json!(ev.ts));
        for (k, v) in ev.payload {
            ev_obj.insert(k, v);
        }
    }
    Json(json!({
        "run_id": run_id,
        "undone": true,
        "undo_count": rec.undo_stack.len(),
        "event": Value::Object(ev_obj),
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct RunEventsQuery {
    #[serde(default)]
    pub since: usize,
}

pub async fn memory_stream_run_events_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    run_id: String,
    query: RunEventsQuery,
) -> Response {
    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let Some(rec) = load_run(&mem_root, &run_id) else {
        return err_resp(StatusCode::NOT_FOUND, "unknown run_id");
    };
    let events: Vec<Result<Event, Infallible>> = rec
        .events
        .into_iter()
        .filter(|e| e.seq >= query.since)
        .map(|e| {
            let mut obj = e.payload;
            obj.insert("seq".to_string(), json!(e.seq));
            obj.insert("ts".to_string(), json!(e.ts));
            Ok(Event::default().data(Value::Object(obj).to_string()))
        })
        .collect();
    Sse::new(futures_util::stream::iter(events))
        .keep_alive(KeepAlive::default())
        .into_response()
}

#[derive(Debug, Default, Deserialize)]
pub struct LegacyRunModePayload {
    #[serde(default = "default_en")]
    pub language: String,
}

pub async fn memory_legacy_mode_stream_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    layer: String,
    key: String,
    mode: &'static str,
    payload: Option<LegacyRunModePayload>,
) -> Response {
    let (lyr, k) = match validate_mem_layer_key(&layer, &key) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let lang = payload
        .map(|p| p.language)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "en".to_string());
    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let rec = execute_memory_run(&paths, &mem_root, lyr, k, mode, &lang, None).await;
    let events: Vec<Result<Event, Infallible>> = rec
        .events
        .into_iter()
        .map(|e| {
            let mut obj = e.payload;
            obj.insert("seq".to_string(), json!(e.seq));
            Ok(Event::default().data(Value::Object(obj).to_string()))
        })
        .collect();
    Sse::new(futures_util::stream::iter(events))
        .keep_alive(KeepAlive::default())
        .into_response()
}

pub async fn memory_doc_lines_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    layer: String,
    key: String,
) -> Response {
    let (lyr, k) = match validate_mem_layer_key(&layer, &key) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let path = mem_doc_path(&mem_root, lyr, k);
    let content =
        fs::read_to_string(&path).unwrap_or_else(|_| format!("# {}\n", default_mem_title(lyr, k)));
    let anchor_re = Regex::new(r"<!--\s*(m_[0-9A-HJKMNP-TV-Z]{26})\s*-->").ok();
    let mut lines_out = Vec::new();
    let mut current_section: Option<String> = None;
    let mut line_no = 0usize;
    for raw in content.lines() {
        let trimmed = raw.trim();
        if trimmed == "---" {
            break;
        }
        line_no += 1;
        let kind = if trimmed.starts_with("# ") {
            "title"
        } else if trimmed.starts_with("## ") {
            current_section = Some(trimmed.trim_start_matches("## ").trim().to_string());
            "section"
        } else if trimmed.starts_with("- ") {
            "entry"
        } else if trimmed.is_empty() {
            "blank"
        } else {
            "text"
        };
        let entry_id = anchor_re.as_ref().and_then(|re| {
            re.captures(raw)
                .and_then(|c| c.get(1))
                .map(|m| m.as_str().to_string())
        });
        lines_out.push(json!({
            "number": line_no,
            "kind": kind,
            "text": strip_entry_anchor(raw),
            "entry_id": entry_id,
            "section": current_section,
        }));
    }
    Json(json!({
        "layer": lyr,
        "key": k,
        "lines": lines_out,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct MemoryApplyOpsPayload {
    #[serde(default)]
    pub ops: Vec<Value>,
}

pub async fn memory_apply_ops_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    layer: String,
    key: String,
    payload: MemoryApplyOpsPayload,
) -> Response {
    let (lyr, k) = match validate_mem_layer_key(&layer, &key) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if lyr == "L3" && k == "preferences" {
        return err_resp(
            StatusCode::METHOD_NOT_ALLOWED,
            "preferences is written by the write_memory tool, not consolidated",
        );
    }
    if payload.ops.is_empty() {
        return Json(json!({
            "accepted": true,
            "reason": "no ops to apply",
            "results": [],
        }))
        .into_response();
    }

    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let path = mem_doc_path(&mem_root, lyr, k);
    let mut lines: Vec<String> = fs::read_to_string(&path)
        .unwrap_or_else(|_| format!("# {}\n\n## Notes\n", default_mem_title(lyr, k)))
        .lines()
        .map(str::to_string)
        .collect();

    let mut results = Vec::new();
    for op in &payload.ops {
        let kind = op
            .get("op")
            .or_else(|| op.get("action"))
            .and_then(Value::as_str)
            .unwrap_or("add")
            .to_ascii_lowercase();
        let entry_id = op
            .get("entry_id")
            .and_then(Value::as_str)
            .map(str::to_string);
        let text = op
            .get("text")
            .or_else(|| op.get("content"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();

        match kind.as_str() {
            "add" | "append" | "insert" => {
                if text.is_empty() {
                    results.push(json!({
                        "status": "skipped",
                        "entry_id": Value::Null,
                        "detail": "empty text",
                    }));
                    continue;
                }
                let id = entry_id.unwrap_or_else(new_memory_entry_id);
                let bullet = if text.starts_with("- ") {
                    format!("{text} <!--{id}-->")
                } else {
                    format!("- {text} <!--{id}-->")
                };
                if !lines.iter().any(|l| l.trim_start().starts_with("## ")) {
                    lines.push("## Notes".to_string());
                }
                lines.push(bullet);
                results.push(json!({
                    "status": "applied",
                    "entry_id": id,
                    "detail": "added entry",
                }));
            }
            "update" | "replace" => {
                let Some(ref target_id) = entry_id else {
                    results.push(json!({
                        "status": "skipped",
                        "entry_id": Value::Null,
                        "detail": "missing entry_id",
                    }));
                    continue;
                };
                if let Some(slot) = lines.iter_mut().find(|l| l.contains(target_id.as_str())) {
                    let bullet = if text.starts_with("- ") {
                        format!("{text} <!--{target_id}-->")
                    } else {
                        format!("- {text} <!--{target_id}-->")
                    };
                    *slot = bullet;
                    results.push(json!({
                        "status": "applied",
                        "entry_id": target_id,
                        "detail": "updated entry",
                    }));
                } else {
                    results.push(json!({
                        "status": "not_found",
                        "entry_id": target_id,
                        "detail": "entry not found",
                    }));
                }
            }
            "delete" | "remove" => {
                let Some(ref target_id) = entry_id else {
                    results.push(json!({
                        "status": "skipped",
                        "entry_id": Value::Null,
                        "detail": "missing entry_id",
                    }));
                    continue;
                };
                let before = lines.len();
                lines.retain(|l| !l.contains(target_id.as_str()));
                if lines.len() < before {
                    results.push(json!({
                        "status": "applied",
                        "entry_id": target_id,
                        "detail": "deleted entry",
                    }));
                } else {
                    results.push(json!({
                        "status": "not_found",
                        "entry_id": target_id,
                        "detail": "entry not found",
                    }));
                }
            }
            other => {
                results.push(json!({
                    "status": "skipped",
                    "entry_id": entry_id,
                    "detail": format!("unsupported op {other}"),
                }));
            }
        }
    }

    let rendered = anchor_new_entries(&lines.join("\n"));
    if let Some(p) = path.parent() {
        let _ = fs::create_dir_all(p);
    }
    if let Err(e) = fs::write(&path, rendered) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e.to_string());
    }

    Json(json!({
        "accepted": true,
        "reason": "applied",
        "results": results,
    }))
    .into_response()
}

fn default_memory_settings() -> Map<String, Value> {
    let mut m = Map::new();
    // Nested MemorySettingsDTO expected by `/settings/memory`, `/memory/l2`, and `/memory/l3`.
    m.insert(
        "update".to_string(),
        json!({ "l2_budget": 20, "l3_budget": 20 }),
    );
    m.insert(
        "audit".to_string(),
        json!({ "l2_budget": 20, "l3_budget": 20 }),
    );
    m.insert(
        "dedup".to_string(),
        json!({ "iterations": 2, "auto_after_update": false }),
    );
    m.insert(
        "merge".to_string(),
        json!({
            "auto_after_update": true,
            "auto_after_audit": true,
            "auto_after_dedup": true,
        }),
    );
    m.insert(
        "chunking".to_string(),
        json!({
            "overlap_ratio": 0.15,
            "boundary": "paragraph",
            "min_chunk_chars": 800,
            "max_chunk_chars": 4000,
        }),
    );
    m.insert(
        "reference".to_string(),
        json!({
            "enforce_required": true,
            "drop_invalid_refs": false,
        }),
    );
    // Legacy flat fields preserved for backwards compatibility.
    m.insert("enabled".to_string(), json!(true));
    m.insert("auto_consolidate".to_string(), json!(false));
    m.insert("auto_interval_hours".to_string(), json!(24));
    m.insert("default_budget".to_string(), json!(20));
    m.insert("dedup_iterations".to_string(), json!(2));
    m.insert("inject_l3_profile".to_string(), json!(true));
    m.insert("inject_l3_preferences".to_string(), json!(true));
    m.insert("inject_l3_recent".to_string(), json!(true));
    m
}

fn merge_memory_settings(dst: &mut Map<String, Value>, src: Map<String, Value>) {
    for (k, v) in src {
        match (dst.get_mut(&k), v) {
            (Some(Value::Object(existing)), Value::Object(incoming)) => {
                for (nk, nv) in incoming {
                    existing.insert(nk, nv);
                }
            }
            (_, other) => {
                dst.insert(k, other);
            }
        }
    }
}

fn memory_settings_path(paths: &RuntimePaths, user: &CurrentUser) -> PathBuf {
    paths
        .user_workspace_root(&user.id, user.is_admin())
        .join("user")
        .join("settings")
        .join("memory_settings.json")
}

pub async fn memory_get_settings_handler(paths: RuntimePaths, user: CurrentUser) -> Response {
    let mut merged = default_memory_settings();
    if let Some(obj) =
        read_json_file(&memory_settings_path(&paths, &user)).and_then(|v| v.as_object().cloned())
    {
        merge_memory_settings(&mut merged, obj);
    }
    Json(Value::Object(merged)).into_response()
}

pub async fn memory_put_settings_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    payload: Map<String, Value>,
) -> Response {
    let path = memory_settings_path(&paths, &user);
    let mut merged = default_memory_settings();
    if let Some(obj) = read_json_file(&path).and_then(|v| v.as_object().cloned()) {
        merge_memory_settings(&mut merged, obj);
    }
    merge_memory_settings(&mut merged, payload);
    let val = Value::Object(merged.clone());
    if let Err(e) = write_json_file(&path, &val) {
        return err_resp(StatusCode::INTERNAL_SERVER_ERROR, e);
    }
    Json(val).into_response()
}

fn scan_surface_entities(paths: &RuntimePaths, user: &CurrentUser, surface: &str) -> Vec<Value> {
    let mut entities = Vec::new();
    match surface {
        "kb" => {
            let root = paths.knowledge_bases_dir_for_user(&user.id, user.is_admin());
            if let Ok(rd) = fs::read_dir(&root) {
                for ent in rd.flatten() {
                    if ent.path().is_dir() {
                        let name = ent.file_name().to_string_lossy().to_string();
                        if !name.starts_with('.') {
                            entities.push(json!({
                                "id": name,
                                "kind": "knowledge_base",
                                "title": name,
                            }));
                        }
                    }
                }
            }
        }
        "cowriter" => {
            let root = cw_docs_root(paths, user);
            for doc in list_cw_docs(&root) {
                entities.push(json!({
                    "id": doc.id,
                    "kind": "document",
                    "title": doc.title,
                    "updated_at": doc.updated_at,
                }));
            }
        }
        "book" => {
            let root = paths.book_dir_for_user(&user.id, user.is_admin());
            if let Ok(rd) = fs::read_dir(&root) {
                for ent in rd.flatten() {
                    if ent.path().is_dir() {
                        let id = ent.file_name().to_string_lossy().to_string();
                        entities.push(json!({
                            "id": id,
                            "kind": "book",
                            "title": id,
                        }));
                    }
                }
            }
        }
        "notebook" => {
            let root = paths.notebook_dir_for_user(&user.id, user.is_admin());
            if let Ok(rd) = fs::read_dir(&root) {
                for ent in rd.flatten() {
                    let name = ent.file_name().to_string_lossy().to_string();
                    entities.push(json!({
                        "id": name,
                        "kind": "notebook_item",
                        "title": name,
                    }));
                }
            }
        }
        _ => {}
    }
    entities.sort_by(|a, b| {
        a.get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .cmp(b.get("id").and_then(Value::as_str).unwrap_or(""))
    });
    entities
}

fn snapshot_dir(mem_root: &Path) -> PathBuf {
    mem_root.join("snapshots")
}

fn compute_snapshot_diff(prev_ids: &HashSet<String>, current: &[Value]) -> Vec<Value> {
    let mut changes = Vec::new();
    let ts = now_iso_utc();
    let cur_ids: HashSet<String> = current
        .iter()
        .filter_map(|e| e.get("id").and_then(Value::as_str).map(str::to_string))
        .collect();
    for e in current {
        if let Some(id) = e.get("id").and_then(Value::as_str)
            && !prev_ids.contains(id)
        {
            changes.push(json!({
                "action": "added",
                "entity_id": id,
                "title": e.get("title").cloned().unwrap_or_else(|| json!(id)),
                "ts": ts,
            }));
        }
    }
    for old_id in prev_ids {
        if !cur_ids.contains(old_id) {
            changes.push(json!({
                "action": "removed",
                "entity_id": old_id,
                "title": old_id,
                "ts": ts,
            }));
        }
    }
    changes
}

pub async fn memory_get_snapshot_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    surface: String,
) -> Response {
    let surf = match validate_mem_surface(&surface) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let entities = scan_surface_entities(&paths, &user, surf);
    let state = read_json_file(&snapshot_dir(&mem_root).join(format!("{surf}.state.json")))
        .unwrap_or_else(|| json!({}));
    let prev_ids: HashSet<String> = state
        .get("entity_ids")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let pending = compute_snapshot_diff(&prev_ids, &entities);
    Json(json!({
        "surface": surf,
        "entities": entities,
        "last_refresh": state.get("last_refresh").cloned().unwrap_or(Value::Null),
        "pending_changes": pending,
    }))
    .into_response()
}

pub async fn memory_refresh_snapshot_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    surface: String,
) -> Response {
    let surf = match validate_mem_surface(&surface) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let sdir = snapshot_dir(&mem_root);
    let _ = fs::create_dir_all(&sdir);
    let state_path = sdir.join(format!("{surf}.state.json"));
    let changes_path = sdir.join(format!("{surf}.changes.jsonl"));

    let entities = scan_surface_entities(&paths, &user, surf);
    let prev_state = read_json_file(&state_path).unwrap_or_else(|| json!({}));
    let prev_ids: HashSet<String> = prev_state
        .get("entity_ids")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let changes = compute_snapshot_diff(&prev_ids, &entities);
    let cur_ids: Vec<String> = entities
        .iter()
        .filter_map(|e| e.get("id").and_then(Value::as_str).map(str::to_string))
        .collect();
    let last_refresh = now_iso_utc();
    let _ = write_json_file(
        &state_path,
        &json!({
            "surface": surf,
            "entity_ids": cur_ids,
            "last_refresh": last_refresh,
        }),
    );

    if !changes.is_empty() {
        let mut lines = fs::read_to_string(&changes_path).unwrap_or_default();
        for ch in &changes {
            lines.push_str(&ch.to_string());
            lines.push('\n');
        }
        let _ = fs::write(&changes_path, lines);
    }

    Json(json!({
        "surface": surf,
        "changes": changes,
        "last_refresh": last_refresh,
    }))
    .into_response()
}

#[derive(Debug, Deserialize)]
pub struct SnapshotChangesQuery {
    #[serde(default = "default_changes_limit")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

fn default_changes_limit() -> usize {
    200
}

pub async fn memory_get_snapshot_changes_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    surface: String,
    query: SnapshotChangesQuery,
) -> Response {
    let surf = match validate_mem_surface(&surface) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let changes_path = snapshot_dir(&mem_root).join(format!("{surf}.changes.jsonl"));
    let limit = query.limit.clamp(1, 1000);
    let all: Vec<Value> = fs::read_to_string(&changes_path)
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .collect();
    let slice: Vec<Value> = all.into_iter().skip(query.offset).take(limit).collect();
    Json(json!({
        "surface": surf,
        "changes": slice,
        "limit": limit,
        "offset": query.offset,
    }))
    .into_response()
}

pub async fn memory_clear_snapshot_changes_handler(
    paths: RuntimePaths,
    user: CurrentUser,
    surface: String,
) -> Response {
    let surf = match validate_mem_surface(&surface) {
        Ok(s) => s,
        Err(resp) => return resp,
    };
    let mem_root = paths.memory_dir_for_user(&user.id, user.is_admin());
    let changes_path = snapshot_dir(&mem_root).join(format!("{surf}.changes.jsonl"));
    let _ = fs::remove_file(&changes_path);
    Json(json!({ "surface": surf, "cleared": true })).into_response()
}
