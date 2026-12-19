//! Unified multi-channel message protocol (`Phase 1` core domain types).
//!
//! Isolates Partner runtime and Agent orchestrator from platform-specific IM APIs,
//! webhook payloads, rate limits, and formatting quirks.

use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::config::is_secret_field;

/// Current UNIX timestamp in seconds.
pub fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Platform-neutral message payload.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MessageContent {
    Text {
        text: String,
    },
    Image {
        file_id: String,
        #[serde(default)]
        url: Option<String>,
        #[serde(default)]
        caption: Option<String>,
    },
    File {
        file_id: String,
        name: String,
        #[serde(default)]
        mime: Option<String>,
    },
    Audio {
        file_id: String,
        #[serde(default)]
        duration_secs: Option<u32>,
    },
    Video {
        file_id: String,
    },
    RichText {
        payload: Value,
    },
    Card {
        payload: Value,
    },
}

impl MessageContent {
    pub fn text(s: impl Into<String>) -> Self {
        Self::Text { text: s.into() }
    }

    /// Extract human-readable text representation suitable for LLM prompts or history logging.
    pub fn as_text(&self) -> String {
        match self {
            Self::Text { text } => text.clone(),
            Self::Image {
                caption, file_id, ..
            } => caption
                .as_deref()
                .filter(|c| !c.trim().is_empty())
                .map(|c| format!("[image:{file_id}] {c}"))
                .unwrap_or_else(|| format!("[image:{file_id}]")),
            Self::File { file_id, name, .. } => format!("[file:{file_id}] {name}"),
            Self::Audio { file_id, .. } => format!("[audio:{file_id}]"),
            Self::Video { file_id } => format!("[video:{file_id}]"),
            Self::RichText { payload } | Self::Card { payload } => payload
                .get("text")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| payload.to_string()),
        }
    }
}

/// Sanitize channel-specific metadata: redact secret-like keys and bound string lengths.
pub fn sanitize_metadata(raw: Value) -> Value {
    const MAX_STR_BYTES: usize = 4096;
    fn walk(val: Value, depth: usize) -> Value {
        if depth > 6 {
            return Value::Null;
        }
        match val {
            Value::Object(map) => {
                let mut out = Map::new();
                for (k, v) in map {
                    if is_secret_field(&k) {
                        out.insert(k, Value::String("***".to_string()));
                    } else {
                        out.insert(k, walk(v, depth + 1));
                    }
                }
                Value::Object(out)
            }
            Value::Array(arr) => Value::Array(
                arr.into_iter()
                    .take(64)
                    .map(|v| walk(v, depth + 1))
                    .collect(),
            ),
            Value::String(s) => {
                if s.len() > MAX_STR_BYTES {
                    let truncated: String = s.chars().take(1024).collect();
                    Value::String(format!("{truncated}…[truncated]"))
                } else {
                    Value::String(s)
                }
            }
            other => other,
        }
    }
    walk(raw, 0)
}

/// Unified inbound message emitted by any `ChannelAdapter`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InboundMessage {
    pub channel_id: String,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub partner_id: String,
    pub sender_id: String,
    pub conversation_id: String,
    #[serde(default)]
    pub thread_id: Option<String>,
    pub message_id: String,
    pub content: MessageContent,
    pub timestamp: i64,
    #[serde(default)]
    pub is_group: bool,
    #[serde(default)]
    pub metadata: Value,
}

fn default_account_id() -> String {
    "default".to_string()
}

impl InboundMessage {
    /// Deterministic internal session key isolating channel, account, conversation, and thread.
    ///
    /// Preserves the legacy `"{channel}:{conversation}"` format for the default account without
    /// thread scoping so existing Partner histories remain 100% compatible.
    pub fn session_key(&self) -> String {
        let base = if self.account_id.is_empty() || self.account_id == "default" {
            format!("{}:{}", self.channel_id, self.conversation_id)
        } else {
            format!(
                "{}:{}:{}",
                self.channel_id, self.account_id, self.conversation_id
            )
        };
        match self.thread_id.as_deref().filter(|t| !t.trim().is_empty()) {
            Some(tid) => format!("{base}:thread:{tid}"),
            None => base,
        }
    }

    /// Idempotency key used by `MessageBus` LRU deduplication.
    pub fn dedup_key(&self) -> String {
        format!(
            "{}|{}|{}|{}",
            self.partner_id, self.channel_id, self.account_id, self.message_id
        )
    }

    /// Convenience accessor for plain text content.
    pub fn text(&self) -> String {
        self.content.as_text()
    }
}

/// Unified outbound message routed back to a `ChannelAdapter`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboundMessage {
    pub channel_id: String,
    #[serde(default = "default_account_id")]
    pub account_id: String,
    pub conversation_id: String,
    #[serde(default)]
    pub reply_to: Option<String>,
    #[serde(default)]
    pub thread_id: Option<String>,
    pub content: MessageContent,
    #[serde(default)]
    pub metadata: Value,
}

impl OutboundMessage {
    pub fn text(
        channel_id: impl Into<String>,
        account_id: impl Into<String>,
        conversation_id: impl Into<String>,
        text: impl Into<String>,
    ) -> Self {
        Self {
            channel_id: channel_id.into(),
            account_id: account_id.into(),
            conversation_id: conversation_id.into(),
            reply_to: None,
            thread_id: None,
            content: MessageContent::text(text),
            metadata: json!({}),
        }
    }
}

/// Platform receipt returned by `ChannelAdapter::send`, enabling subsequent edits or replies.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MessageReceipt {
    pub channel_id: String,
    pub conversation_id: String,
    pub message_id: String,
    pub sent_at: i64,
}

/// Capability descriptor allowing `StreamingResponseRouter` to adapt output per platform.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChannelCapabilities {
    pub text: bool,
    pub image: bool,
    pub file: bool,
    pub audio: bool,
    pub video: bool,
    pub rich_text: bool,
    pub edit_message: bool,
    pub reply_message: bool,
    pub streaming: bool,
    pub group_chat: bool,
    pub max_text_len: usize,
    pub stream_edit_interval_ms: u64,
}

impl Default for ChannelCapabilities {
    fn default() -> Self {
        Self {
            text: true,
            image: false,
            file: false,
            audio: false,
            video: false,
            rich_text: false,
            edit_message: false,
            reply_message: false,
            streaming: false,
            group_chat: true,
            max_text_len: 4000,
            stream_edit_interval_ms: 700,
        }
    }
}

/// Sanitized setup/onboarding state surfaced to the Partner WebUI (e.g. QR login payload).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ChannelSetupState {
    pub status: String,
    #[serde(default)]
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qr_payload: Option<String>,
    #[serde(default)]
    pub revision: u64,
}

/// Lifecycle state of an adapter account instance.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ChannelConnectionState {
    Disabled,
    Starting,
    Connected,
    Reconnecting,
    Stopped,
    Error,
}

/// Live health and observability metrics for a single channel account.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelHealth {
    pub channel_type: String,
    pub account_id: String,
    pub enabled: bool,
    pub connected: bool,
    pub state: ChannelConnectionState,
    pub last_event_at: Option<i64>,
    pub last_error: Option<String>,
    pub inbound_count: u64,
    pub outbound_ok: u64,
    pub outbound_err: u64,
    pub reconnect_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_state: Option<ChannelSetupState>,
}

impl ChannelHealth {
    pub fn new(
        channel_type: impl Into<String>,
        account_id: impl Into<String>,
        enabled: bool,
    ) -> Self {
        Self {
            channel_type: channel_type.into(),
            account_id: account_id.into(),
            enabled,
            connected: false,
            state: if enabled {
                ChannelConnectionState::Starting
            } else {
                ChannelConnectionState::Disabled
            },
            last_event_at: None,
            last_error: None,
            inbound_count: 0,
            outbound_ok: 0,
            outbound_err: 0,
            reconnect_count: 0,
            setup_state: None,
        }
    }
}

/// Per-channel account configuration extracted from `PartnerConfig::channels`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelAccountConfig {
    pub partner_id: String,
    pub channel_type: String,
    pub account_id: String,
    pub enabled: bool,
    pub allow_from: Vec<String>,
    pub raw: Value,
}

impl ChannelAccountConfig {
    pub fn from_partner_channel(
        partner_id: impl Into<String>,
        channel_type: impl Into<String>,
        raw: Value,
    ) -> Self {
        let enabled = raw.get("enabled").and_then(Value::as_bool).unwrap_or(false);
        let account_id = raw
            .get("account_id")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("default")
            .to_string();
        let allow_from = raw
            .get("allow_from")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        Self {
            partner_id: partner_id.into(),
            channel_type: channel_type.into().trim().to_ascii_lowercase(),
            account_id,
            enabled,
            allow_from,
            raw,
        }
    }

    pub fn str_field(&self, key: &str) -> String {
        self.raw
            .get(key)
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string()
    }
}
