//! Serialized session, message, turn, and event DTOs matching Python's
//! `SQLiteSessionStore` and `deeptutor/api/routers/sessions.py` JSON contracts.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Maximum character length of a `tool_result`/`observation` event payload returned to the UI.
pub const MAX_EVENT_PAYLOAD: usize = 1024 * 1024;
const TRUNCATION_NOTICE: &str = "\n\n[... content truncated]";
const PRIVATE_METADATA_KEYS: &[&str] = &["provider_response_state", "model_turn"];

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionSummary {
    pub id: String,
    pub session_id: String,
    pub title: String,
    pub created_at: f64,
    pub updated_at: f64,
    pub compressed_summary: String,
    pub summary_up_to_msg_id: i64,
    pub preferences: Value,
    pub message_count: i64,
    pub status: String,
    pub active_turn_id: String,
    pub capability: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content_workspace_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub search_match: Option<SearchMatchPreview>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SearchMatchPreview {
    pub field: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    pub excerpt: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SearchSessionsResult {
    pub sessions: Vec<SessionSummary>,
    pub total: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MessageRecord {
    pub id: i64,
    pub session_id: String,
    pub role: String,
    pub content: String,
    pub capability: String,
    pub events: Vec<Value>,
    pub attachments: Vec<Value>,
    pub metadata: Value,
    pub created_at: f64,
    pub parent_message_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trace: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TurnRecord {
    pub id: String,
    pub turn_id: String,
    pub session_id: String,
    pub capability: String,
    pub status: String,
    pub error: String,
    pub created_at: f64,
    pub updated_at: f64,
    pub finished_at: Option<f64>,
    pub last_seq: i64,
    pub owner_id: String,
    pub fencing_token: i64,
    pub state_version: i64,
    pub failure_code: String,
    pub retryable: bool,
    pub assistant_message_id: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TurnEventRecord {
    pub seq: i64,
    #[serde(rename = "type")]
    pub event_type: String,
    pub source: String,
    pub stage: String,
    pub content: String,
    pub metadata: Value,
    pub timestamp: f64,
    pub turn_id: String,
    pub session_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct SessionDetail {
    pub id: String,
    pub session_id: String,
    pub title: String,
    pub created_at: f64,
    pub updated_at: f64,
    pub compressed_summary: String,
    pub summary_up_to_msg_id: i64,
    pub preferences: Value,
    pub message_count: i64,
    pub status: String,
    pub active_turn_id: String,
    pub capability: String,
    pub messages: Vec<MessageRecord>,
    pub active_turns: Vec<TurnRecord>,
}

/// Remove provider-private replay state keys (`provider_response_state`, `model_turn`)
/// matching `deeptutor/services/session/provider_response_state.py`.
pub fn redact_private_message_metadata(messages: &mut [MessageRecord]) {
    for msg in messages {
        if let Value::Object(ref mut map) = msg.metadata {
            for key in PRIVATE_METADATA_KEYS {
                map.remove(*key);
            }
        }
    }
}

/// Cap oversized `tool_result`/`observation` event payloads matching `routers/sessions.py`.
pub fn truncate_oversized_events(messages: &mut [MessageRecord], limit: usize) {
    fn cap_field(obj: &mut Map<String, Value>, field: &str, limit: usize) -> bool {
        if let Some(Value::String(s)) = obj.get_mut(field)
            && s.chars().count() > limit
        {
            let truncated: String = s.chars().take(limit).collect();
            *s = format!("{truncated}{TRUNCATION_NOTICE}");
            return true;
        }
        false
    }

    for msg in messages {
        for event in &mut msg.events {
            let Some(obj) = event.as_object_mut() else {
                continue;
            };
            let is_truncatable = obj
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|t| t == "tool_result" || t == "observation");
            if !is_truncatable {
                continue;
            }
            let mut truncated = cap_field(obj, "content", limit);
            if let Some(tool_meta) = obj
                .get_mut("metadata")
                .and_then(Value::as_object_mut)
                .and_then(|m| m.get_mut("tool_metadata"))
                .and_then(Value::as_object_mut)
            {
                truncated = cap_field(tool_meta, "content", limit) || truncated;
                truncated = cap_field(tool_meta, "answer", limit) || truncated;
            }
            if truncated {
                obj.insert("_truncated".to_string(), Value::Bool(true));
            }
        }
    }
}

/// Attach orphaned failed turns to their matching user message metadata,
/// matching `routers/sessions.py::_attach_orphaned_failed_turns`.
pub fn attach_orphaned_failed_turns(messages: &mut [MessageRecord], turns: &[TurnRecord]) {
    let user_indices: Vec<(usize, i64, f64, String)> = messages
        .iter()
        .enumerate()
        .filter(|(_, m)| m.role == "user")
        .map(|(idx, m)| {
            let turn_id = m
                .metadata
                .get("turn_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string();
            (idx, m.id, m.created_at, turn_id)
        })
        .collect();

    for turn in turns {
        let turn_id = &turn.id;
        let started = turn.created_at;
        let finished = turn.finished_at.unwrap_or(turn.updated_at);

        let matched = user_indices
            .iter()
            .find(|(_, _, _, tid)| !tid.is_empty() && tid == turn_id)
            .or_else(|| {
                user_indices
                    .iter()
                    .find(|(_, _, created, _)| started <= *created && *created <= finished)
            });

        let Some(&(user_idx, user_msg_id, _, _)) = matched else {
            continue;
        };

        let answered = messages.iter().any(|m| {
            m.role == "assistant"
                && m.parent_message_id == Some(user_msg_id)
                && m.created_at >= started
        });
        if answered {
            continue;
        }

        let msg = &mut messages[user_idx];
        if !msg.metadata.is_object() {
            msg.metadata = Value::Object(Map::new());
        }
        if let Value::Object(ref mut map) = msg.metadata {
            let prev_finished = map
                .get("orphaned_failed_turn")
                .and_then(|v| v.get("finished_at"))
                .and_then(Value::as_f64)
                .unwrap_or(f64::NEG_INFINITY);
            if prev_finished > finished {
                continue;
            }
            map.insert(
                "orphaned_failed_turn".to_string(),
                serde_json::json!({
                    "turn_id": turn_id,
                    "error": turn.error,
                    "failure_code": turn.failure_code,
                    "retryable": turn.retryable,
                    "finished_at": finished,
                }),
            );
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteTurnMessageResult {
    pub deleted: bool,
    pub attachment_ids: Vec<String>,
    pub turn_id: Option<String>,
    pub was_active: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deleted_message_ids: Vec<i64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub detached_thread_ids: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportedMessageInput {
    pub role: String,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub created_at: Option<f64>,
    #[serde(default)]
    pub metadata: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImportSessionResult {
    pub session_id: String,
    pub imported: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated: Option<bool>,
    pub message_count: usize,
}
