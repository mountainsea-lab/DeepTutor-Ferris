//! Core Rust turn execution runtime for DeepTutor (Phase 2).
//!
//! Mirrors:
//! - `deeptutor/api/contracts/turn_protocol.py` (protocol v2.0 wire types)
//! - `deeptutor/runtime/agentic/think_stream.py` (`InlineThinkFilter`)
//! - `deeptutor/runtime/agentic/loop.py` & `tool_dispatch.py` (multi-round tool loop + `ask_user` pause)
//! - `deeptutor/runtime/stream_bus.py` (`StreamBus` + durable `TurnCoordinator`)
//! - Multi-provider native streaming (OpenAI Chat Completions, Anthropic Messages, Google Gemini)

pub mod attachments;
pub mod capabilities;
pub mod executor;
pub mod llm_config;
pub mod protocol;
pub mod sse_client;
pub mod stream_bus;
pub mod think_stream;
pub mod tools;

pub use executor::{RegenerateOutcome, TurnCoordinator};
pub use llm_config::{
    AdmissionDecision, ResolvedLlmProfile, WireProtocol, check_native_admission,
    check_native_admission_for_user, resolve_active_llm,
};
pub use protocol::{
    ActiveTurnInfo, ClientCommand, CommandAckEvent, PROTOCOL_VERSION, PongEvent,
    ProtocolErrorEvent, ServerEvent, StartTurnPayload, StreamEvent, StreamEventType,
    TurnFailureCode, TurnQueryState, TurnStatus, UserAnswer,
};
pub use sse_client::{
    ChatMessage, ImageAttachment, LlmStepResult, LlmStreamChunk, LlmUsage, ToolCall, ToolSchema,
    complete_text, stream_chat_completions, stream_llm_step,
};
pub use think_stream::{InlineThinkFilter, ThinkSegmentKind};
pub use tools::{NATIVE_TOOL_NAMES, NativeToolRegistry, is_native_tool_name};
