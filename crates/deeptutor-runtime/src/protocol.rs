//! Canonical v2.0 wire models matching `deeptutor/api/contracts/turn_protocol.py`
//! and `web/contracts/schema/turn-protocol.json`.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub const PROTOCOL_VERSION: &str = "2.0";
pub const MINIMUM_WEB_PROTOCOL_VERSION: &str = "2.0";

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnStatus {
    Queued,
    Running,
    WaitingInput,
    Completed,
    Failed,
    Cancelled,
}

impl TurnStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::WaitingInput => "waiting_input",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnQueryState {
    Queued,
    Running,
    WaitingInput,
    Recovering,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TurnFailureCode {
    WorkerLost,
    LeaseLost,
    CoordinationUnavailable,
    ProviderError,
    InternalError,
    Rejected,
    ServerShutdown,
}

impl TurnFailureCode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::WorkerLost => "worker_lost",
            Self::LeaseLost => "lease_lost",
            Self::CoordinationUnavailable => "coordination_unavailable",
            Self::ProviderError => "provider_error",
            Self::InternalError => "internal_error",
            Self::Rejected => "rejected",
            Self::ServerShutdown => "server_shutdown",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StreamEventType {
    StageStart,
    StageEnd,
    Thinking,
    Observation,
    Content,
    ToolCall,
    ToolResult,
    Progress,
    Sources,
    Result,
    Error,
    Session,
    SessionMeta,
    WaitForInput,
    Done,
}

impl StreamEventType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::StageStart => "stage_start",
            Self::StageEnd => "stage_end",
            Self::Thinking => "thinking",
            Self::Observation => "observation",
            Self::Content => "content",
            Self::ToolCall => "tool_call",
            Self::ToolResult => "tool_result",
            Self::Progress => "progress",
            Self::Sources => "sources",
            Self::Result => "result",
            Self::Error => "error",
            Self::Session => "session",
            Self::SessionMeta => "session_meta",
            Self::WaitForInput => "wait_for_input",
            Self::Done => "done",
        }
    }

    pub fn from_wire_str(raw: &str) -> Option<Self> {
        match raw {
            "stage_start" => Some(Self::StageStart),
            "stage_end" => Some(Self::StageEnd),
            "thinking" => Some(Self::Thinking),
            "observation" => Some(Self::Observation),
            "content" => Some(Self::Content),
            "tool_call" => Some(Self::ToolCall),
            "tool_result" => Some(Self::ToolResult),
            "progress" => Some(Self::Progress),
            "sources" => Some(Self::Sources),
            "result" => Some(Self::Result),
            "error" => Some(Self::Error),
            "session" => Some(Self::Session),
            "session_meta" => Some(Self::SessionMeta),
            "wait_for_input" => Some(Self::WaitForInput),
            "done" => Some(Self::Done),
            _ => None,
        }
    }
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

fn deserialize_null_true<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<bool>::deserialize(deserializer)?.unwrap_or(true))
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StartTurnPayload {
    pub content: String,
    #[serde(default)]
    pub client_submission_id: Option<String>,
    #[serde(default)]
    pub capability: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub tools: Option<Vec<String>>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub knowledge_bases: Vec<String>,
    #[serde(default)]
    pub language: Option<String>,
    #[serde(default)]
    pub reply_language_override: Option<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub config: Map<String, Value>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub notebook_references: Vec<Value>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub history_references: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub partner_group_references: Vec<Value>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub question_notebook_references: Vec<i64>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub book_references: Vec<Value>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub reading_references: Vec<Value>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub memory_references: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub attachments: Vec<Value>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub skills: Vec<String>,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub mcp: Vec<String>,
    #[serde(default)]
    pub persona: Option<String>,
    #[serde(default)]
    pub create_target: Option<String>,
    #[serde(default)]
    pub llm_selection: Option<Value>,
    #[serde(default)]
    pub workspace_mode: Option<String>,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub mastery_path_id: Option<String>,
    #[serde(default)]
    pub note_document_id: Option<String>,
    #[serde(default)]
    pub reading_material_id: Option<String>,
    #[serde(default)]
    pub timed_media_id: Option<String>,
    #[serde(default)]
    pub parent_message_id: Option<Value>,
    #[serde(default = "default_true", deserialize_with = "deserialize_null_true")]
    pub persist_user_message: bool,
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub regenerate: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserAnswer {
    #[serde(rename = "questionId")]
    pub question_id: String,
    #[serde(default)]
    pub text: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientCommand {
    #[serde(alias = "message")]
    StartTurn(Box<StartTurnPayload>),
    SubscribeTurn {
        turn_id: String,
        #[serde(default)]
        after_seq: i64,
    },
    SubscribeSession {
        session_id: String,
        #[serde(default)]
        after_seq: i64,
    },
    ResumeFrom {
        turn_id: String,
        #[serde(default)]
        seq: i64,
    },
    Unsubscribe {
        #[serde(default)]
        turn_id: Option<String>,
        #[serde(default)]
        session_id: Option<String>,
    },
    CancelTurn {
        turn_id: String,
        command_id: String,
    },
    Regenerate {
        session_id: String,
        #[serde(default)]
        overrides: Map<String, Value>,
    },
    SubmitUserReply {
        turn_id: String,
        #[serde(default)]
        text: Option<String>,
        #[serde(default)]
        answers: Option<Vec<UserAnswer>>,
        command_id: String,
    },
    UserInput {
        turn_id: String,
        content: String,
        command_id: String,
        #[serde(default)]
        withdraw: Option<String>,
    },
    CheckActiveTurn {
        session_id: String,
    },
    Ping,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamEvent {
    #[serde(rename = "type")]
    pub event_type: StreamEventType,
    #[serde(default)]
    pub source: String,
    #[serde(default)]
    pub stage: String,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub metadata: Value,
    #[serde(default)]
    pub session_id: String,
    #[serde(default)]
    pub turn_id: String,
    #[serde(default)]
    pub seq: i64,
    pub timestamp: f64,
    pub protocol_version: String,
}

impl StreamEvent {
    pub fn is_terminal(&self) -> bool {
        matches!(self.event_type, StreamEventType::Done)
            || (matches!(self.event_type, StreamEventType::Error)
                && self
                    .metadata
                    .get("turn_terminal")
                    .and_then(Value::as_bool)
                    .unwrap_or(false))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveTurnInfo {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub turn_id: String,
    pub status: String,
    pub owner_id: String,
    pub protocol_version: &'static str,
}

impl ActiveTurnInfo {
    pub fn none() -> Self {
        Self {
            kind: "active_turn_info",
            turn_id: String::new(),
            status: "none".to_string(),
            owner_id: String::new(),
            protocol_version: PROTOCOL_VERSION,
        }
    }

    pub fn active(turn_id: String, status: String, owner_id: String) -> Self {
        Self {
            kind: "active_turn_info",
            turn_id,
            status,
            owner_id,
            protocol_version: PROTOCOL_VERSION,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PongEvent {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub protocol_version: &'static str,
}

impl PongEvent {
    pub fn new() -> Self {
        Self {
            kind: "pong",
            protocol_version: PROTOCOL_VERSION,
        }
    }
}

impl Default for PongEvent {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommandAckEvent {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub command_id: String,
    pub command_type: String,
    pub accepted: bool,
    pub turn_id: String,
    pub error_code: String,
    pub message: String,
    pub protocol_version: &'static str,
}

impl CommandAckEvent {
    pub fn ok(
        command_id: impl Into<String>,
        command_type: impl Into<String>,
        turn_id: impl Into<String>,
    ) -> Self {
        Self {
            kind: "command_ack",
            command_id: command_id.into(),
            command_type: command_type.into(),
            accepted: true,
            turn_id: turn_id.into(),
            error_code: String::new(),
            message: String::new(),
            protocol_version: PROTOCOL_VERSION,
        }
    }

    pub fn rejected(
        command_id: impl Into<String>,
        command_type: impl Into<String>,
        turn_id: impl Into<String>,
        error_code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            kind: "command_ack",
            command_id: command_id.into(),
            command_type: command_type.into(),
            accepted: false,
            turn_id: turn_id.into(),
            error_code: error_code.into(),
            message: message.into(),
            protocol_version: PROTOCOL_VERSION,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProtocolErrorEvent {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub error_code: String,
    pub message: String,
    pub retryable: bool,
    pub session_id: String,
    pub turn_id: String,
    pub protocol_version: &'static str,
}

impl ProtocolErrorEvent {
    pub fn new(
        error_code: impl Into<String>,
        message: impl Into<String>,
        retryable: bool,
        session_id: impl Into<String>,
        turn_id: impl Into<String>,
    ) -> Self {
        Self {
            kind: "protocol_error",
            error_code: error_code.into(),
            message: message.into(),
            retryable,
            session_id: session_id.into(),
            turn_id: turn_id.into(),
            protocol_version: PROTOCOL_VERSION,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum ServerEvent {
    Stream(StreamEvent),
    ActiveTurn(ActiveTurnInfo),
    Pong(PongEvent),
    CommandAck(CommandAckEvent),
    ProtocolError(ProtocolErrorEvent),
}

/// Parse and validate an incoming raw WebSocket text frame against protocol v2.0.
pub fn parse_client_command(raw: &str) -> Result<(ClientCommand, Value), Box<ProtocolErrorEvent>> {
    let decoded: Value = serde_json::from_str(raw).map_err(|_| {
        Box::new(ProtocolErrorEvent::new(
            "invalid_json",
            "Invalid JSON.",
            false,
            "",
            "",
        ))
    })?;
    let Some(obj) = decoded.as_object() else {
        return Err(Box::new(ProtocolErrorEvent::new(
            "invalid_command",
            "WebSocket commands must be JSON objects.",
            false,
            "",
            "",
        )));
    };
    if obj.get("protocol_version").and_then(Value::as_str) != Some(PROTOCOL_VERSION) {
        return Err(Box::new(ProtocolErrorEvent::new(
            "unsupported_protocol_version",
            format!("Unsupported or missing protocol_version; expected {PROTOCOL_VERSION}."),
            false,
            "",
            "",
        )));
    }
    let cmd: ClientCommand = serde_json::from_value(decoded.clone()).map_err(|err| {
        tracing::warn!(error = %err, "Failed to parse WebSocket ClientCommand");
        Box::new(ProtocolErrorEvent::new(
            "invalid_command",
            "Command does not match the turn protocol.",
            false,
            "",
            "",
        ))
    })?;
    Ok((cmd, decoded))
}
