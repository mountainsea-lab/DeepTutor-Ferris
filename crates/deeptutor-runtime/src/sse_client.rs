//! Multi-provider async SSE streaming LLM client for DeepTutor.
//!
//! Supports three native wire protocols without external SDK dependencies:
//! 1. **OpenAI Chat Completions** (`/chat/completions` — OpenAI, DeepSeek, OpenRouter,
//!    Ollama, SiliconFlow, vLLM, Moonshot, Zhipu, Groq, xAI, Mistral, etc.)
//!    including streaming `delta.tool_calls` assembly, `reasoning_content`, and `InlineThinkFilter`.
//! 2. **Anthropic Messages** (`/messages` / `/v1/messages` — Claude & Anthropic-format endpoints)
//!    including `thinking` blocks, `text` deltas, `tool_use` JSON deltas, and `usage`.
//! 3. **Google Gemini Native** (`/models/{model}:streamGenerateContent?alt=sse`)
//!    including `thought` parts, `text` parts, `functionCall` parts, and `usageMetadata`.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use base64::Engine as _;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use thiserror::Error;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::llm_config::{ResolvedLlmProfile, WireProtocol};
use crate::think_stream::{InlineThinkFilter, ThinkSegmentKind};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    /// Raw JSON object string of arguments as emitted by the model.
    pub arguments: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolSchema {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ImageAttachment {
    pub mime_type: String,
    pub base64_data: String,
}

impl ImageAttachment {
    /// Load a local image file and encode it as base64 if within `max_bytes`.
    pub fn from_file(path: &Path, max_bytes: usize) -> Result<Self, String> {
        let bytes = std::fs::read(path)
            .map_err(|e| format!("Failed reading image {}: {e}", path.display()))?;
        if bytes.is_empty() {
            return Err(format!("Image {} is empty", path.display()));
        }
        if bytes.len() > max_bytes {
            return Err(format!(
                "Image {} exceeds vision size limit ({} > {} bytes)",
                path.display(),
                bytes.len(),
                max_bytes
            ));
        }
        let mime_type = infer_image_mime(path, &bytes).to_string();
        let base64_data = base64::engine::general_purpose::STANDARD.encode(&bytes);
        Ok(Self {
            mime_type,
            base64_data,
        })
    }

    pub fn data_url(&self) -> String {
        format!("data:{};base64,{}", self.mime_type, self.base64_data)
    }
}

fn infer_image_mime(path: &Path, bytes: &[u8]) -> &'static str {
    if bytes.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        return "image/png";
    }
    if bytes.starts_with(&[0xFF, 0xD8, 0xFF]) {
        return "image/jpeg";
    }
    if bytes.len() >= 12 && &bytes[0..4] == b"RIFF" && &bytes[8..12] == b"WEBP" {
        return "image/webp";
    }
    if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") {
        return "image/gif";
    }
    match path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "png" => "image/png",
        "webp" => "image/webp",
        "gif" => "image/gif",
        _ => "image/jpeg",
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: String,
    #[serde(default)]
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<ImageAttachment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<ToolCall>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_content: Option<String>,
}

impl ChatMessage {
    pub fn system(content: impl Into<String>) -> Self {
        Self {
            role: "system".to_string(),
            content: content.into(),
            images: Vec::new(),
            tool_calls: None,
            tool_call_id: None,
            name: None,
            reasoning_content: None,
        }
    }

    pub fn user(content: impl Into<String>) -> Self {
        Self {
            role: "user".to_string(),
            content: content.into(),
            images: Vec::new(),
            tool_calls: None,
            tool_call_id: None,
            name: None,
            reasoning_content: None,
        }
    }

    pub fn user_with_images(content: impl Into<String>, images: Vec<ImageAttachment>) -> Self {
        Self {
            role: "user".to_string(),
            content: content.into(),
            images,
            tool_calls: None,
            tool_call_id: None,
            name: None,
            reasoning_content: None,
        }
    }

    pub fn assistant(content: impl Into<String>) -> Self {
        Self {
            role: "assistant".to_string(),
            content: content.into(),
            images: Vec::new(),
            tool_calls: None,
            tool_call_id: None,
            name: None,
            reasoning_content: None,
        }
    }

    pub fn assistant_with_tools(
        content: impl Into<String>,
        tool_calls: Vec<ToolCall>,
        reasoning_content: Option<String>,
    ) -> Self {
        Self {
            role: "assistant".to_string(),
            content: content.into(),
            images: Vec::new(),
            tool_calls: if tool_calls.is_empty() {
                None
            } else {
                Some(tool_calls)
            },
            tool_call_id: None,
            name: None,
            reasoning_content: reasoning_content.filter(|s| !s.is_empty()),
        }
    }

    pub fn tool_result(
        tool_call_id: impl Into<String>,
        name: impl Into<String>,
        content: impl Into<String>,
    ) -> Self {
        Self {
            role: "tool".to_string(),
            content: content.into(),
            images: Vec::new(),
            tool_calls: None,
            tool_call_id: Some(tool_call_id.into()),
            name: Some(name.into()),
            reasoning_content: None,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct LlmUsage {
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub total_tokens: u64,
}

impl LlmUsage {
    pub fn accumulate(&mut self, other: &LlmUsage) {
        self.prompt_tokens += other.prompt_tokens;
        self.completion_tokens += other.completion_tokens;
        self.total_tokens += other.total_tokens;
    }
}

#[derive(Debug, Clone)]
pub enum LlmStreamChunk {
    Thinking(String),
    Content(String),
    Usage(LlmUsage),
    Done,
}

#[derive(Debug, Clone, Default)]
pub struct LlmStepResult {
    pub content: String,
    pub reasoning_content: String,
    pub tool_calls: Vec<ToolCall>,
    pub finish_reason: String,
    pub usage: LlmUsage,
}

impl LlmStepResult {
    pub fn finish_was_truncated(&self) -> bool {
        matches!(
            self.finish_reason.to_ascii_lowercase().as_str(),
            "length" | "max_tokens" | "max_output_tokens"
        )
    }
}

fn format_reqwest_error(err: &reqwest::Error) -> String {
    let mut parts = vec![err.to_string()];
    let mut cur = std::error::Error::source(err);
    while let Some(src) = cur {
        let s = src.to_string();
        if !parts.iter().any(|p| p == &s) {
            parts.push(s);
        }
        cur = src.source();
    }
    parts.join(": ")
}

#[derive(Debug, Error)]
pub enum LlmError {
    #[error("HTTP request failed: {}", format_reqwest_error(.0))]
    Http(#[from] reqwest::Error),
    #[error("Provider returned HTTP {status}: {body}")]
    ProviderStatus { status: u16, body: String },
    #[error("Upstream LLM stream stalled with no data for {0}s")]
    StreamTimeout(u64),
    #[error("Unsupported wire protocol for binding `{0}`")]
    UnsupportedProtocol(String),
    #[error("Turn cancelled")]
    Cancelled,
}

fn sse_idle_timeout() -> Duration {
    let secs = std::env::var("DEEPTUTOR_LLM_STREAM_IDLE_TIMEOUT_SECS")
        .ok()
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(|s| s.clamp(15, 600))
        .unwrap_or(90);
    Duration::from_secs(secs)
}

/// Backward-compatible helper streaming a single OpenAI-compatible step without tools.
pub async fn stream_chat_completions(
    client: &reqwest::Client,
    profile: &ResolvedLlmProfile,
    messages: &[ChatMessage],
    cancel: CancellationToken,
    tx: mpsc::Sender<LlmStreamChunk>,
) -> Result<(), LlmError> {
    let _ = stream_llm_step(client, profile, messages, &[], cancel, tx).await?;
    Ok(())
}

/// Stream one LLM step (OpenAI / Anthropic / Gemini) with optional function-calling schemas,
/// forwarding live `Thinking`/`Content` chunks to `tx` and returning the assembled step result.
pub async fn stream_llm_step(
    client: &reqwest::Client,
    profile: &ResolvedLlmProfile,
    messages: &[ChatMessage],
    tools: &[ToolSchema],
    cancel: CancellationToken,
    tx: mpsc::Sender<LlmStreamChunk>,
) -> Result<LlmStepResult, LlmError> {
    match profile.wire_protocol() {
        Some(WireProtocol::OpenAiChatCompletions) => {
            stream_openai_step(client, profile, messages, tools, cancel, tx).await
        }
        Some(WireProtocol::AnthropicMessages) => {
            stream_anthropic_step(client, profile, messages, tools, cancel, tx).await
        }
        Some(WireProtocol::GeminiGenerateContent) => {
            stream_gemini_step(client, profile, messages, tools, cancel, tx).await
        }
        None => Err(LlmError::UnsupportedProtocol(profile.binding.clone())),
    }
}

/// Non-streaming convenience wrapper for auxiliary tool LLM calls (`brainstorm`, `reason`).
pub async fn complete_text(
    client: &reqwest::Client,
    profile: &ResolvedLlmProfile,
    messages: &[ChatMessage],
    cancel: CancellationToken,
) -> Result<(String, LlmUsage), LlmError> {
    let (tx, mut rx) = mpsc::channel(64);
    let drain = tokio::spawn(async move { while rx.recv().await.is_some() {} });
    let step = stream_llm_step(client, profile, messages, &[], cancel, tx).await?;
    let _ = drain.await;
    Ok((step.content, step.usage))
}

// ── 1. OpenAI-Compatible Chat Completions SSE ───────────────────────

fn openai_endpoint(base_url: &str) -> String {
    let trimmed = base_url.trim().trim_end_matches('/');
    if trimmed.ends_with("/chat/completions") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/chat/completions")
    }
}

fn serialize_openai_messages(messages: &[ChatMessage]) -> Vec<Value> {
    messages
        .iter()
        .map(|m| {
            let mut obj = Map::new();
            obj.insert("role".to_string(), json!(m.role));
            if let Some(ref calls) = m.tool_calls
                && !calls.is_empty()
            {
                if m.content.is_empty() {
                    obj.insert("content".to_string(), Value::Null);
                } else {
                    obj.insert("content".to_string(), json!(m.content));
                }
                let encoded: Vec<Value> = calls
                    .iter()
                    .map(|c| {
                        json!({
                            "id": c.id,
                            "type": "function",
                            "function": {
                                "name": c.name,
                                "arguments": c.arguments,
                            }
                        })
                    })
                    .collect();
                obj.insert("tool_calls".to_string(), Value::Array(encoded));
                if let Some(ref reasoning) = m.reasoning_content {
                    obj.insert("reasoning_content".to_string(), json!(reasoning));
                }
            } else if !m.images.is_empty() {
                let mut parts = Vec::with_capacity(m.images.len() + 1);
                if !m.content.is_empty() {
                    parts.push(json!({ "type": "text", "text": m.content }));
                }
                for img in &m.images {
                    parts.push(json!({
                        "type": "image_url",
                        "image_url": { "url": img.data_url() }
                    }));
                }
                obj.insert("content".to_string(), Value::Array(parts));
            } else {
                obj.insert("content".to_string(), json!(m.content));
            }
            if let Some(ref cid) = m.tool_call_id {
                obj.insert("tool_call_id".to_string(), json!(cid));
            }
            if let Some(ref name) = m.name {
                obj.insert("name".to_string(), json!(name));
            }
            Value::Object(obj)
        })
        .collect()
}

#[derive(Default)]
struct OpenAiToolCallAcc {
    id: String,
    name: String,
    arguments: String,
}

async fn stream_openai_step(
    client: &reqwest::Client,
    profile: &ResolvedLlmProfile,
    messages: &[ChatMessage],
    tools: &[ToolSchema],
    cancel: CancellationToken,
    tx: mpsc::Sender<LlmStreamChunk>,
) -> Result<LlmStepResult, LlmError> {
    let url = openai_endpoint(&profile.base_url);
    let api_key = if profile.api_key.trim().is_empty() {
        "sk-no-key-required"
    } else {
        profile.api_key.trim()
    };

    let mut body = json!({
        "model": profile.model,
        "messages": serialize_openai_messages(messages),
        "stream": true,
        "stream_options": { "include_usage": true }
    });
    if !tools.is_empty()
        && let Some(obj) = body.as_object_mut()
    {
        let tool_defs: Vec<Value> = tools
            .iter()
            .map(|t| {
                json!({
                    "type": "function",
                    "function": {
                        "name": t.name,
                        "description": t.description,
                        "parameters": t.parameters,
                    }
                })
            })
            .collect();
        obj.insert("tools".to_string(), Value::Array(tool_defs));
    }

    let mut req = client
        .post(&url)
        .bearer_auth(api_key)
        .header("Accept", "text/event-stream")
        .json(&body);
    for (k, v) in &profile.extra_headers {
        req = req.header(k, v);
    }

    let resp = tokio::select! {
        () = cancel.cancelled() => return Err(LlmError::Cancelled),
        res = req.send() => res?,
    };
    let status = resp.status();
    if !status.is_success() {
        let err_body = resp.text().await.unwrap_or_default();
        return Err(LlmError::ProviderStatus {
            status: status.as_u16(),
            body: err_body.chars().take(1024).collect(),
        });
    }

    let mut byte_stream = resp.bytes_stream();
    let mut line_buf = String::new();
    let mut think_filter = InlineThinkFilter::new();
    let mut result = LlmStepResult::default();
    let mut tool_acc: BTreeMap<usize, OpenAiToolCallAcc> = BTreeMap::new();

    let idle_timeout = sse_idle_timeout();
    loop {
        let next_chunk = tokio::select! {
            () = cancel.cancelled() => return Err(LlmError::Cancelled),
            res = tokio::time::timeout(idle_timeout, byte_stream.next()) => match res {
                Ok(chunk) => chunk,
                Err(_) => return Err(LlmError::StreamTimeout(idle_timeout.as_secs())),
            },
        };
        let Some(chunk_res) = next_chunk else {
            break;
        };
        let bytes = chunk_res?;
        line_buf.push_str(&String::from_utf8_lossy(&bytes));

        while let Some(nl_pos) = line_buf.find('\n') {
            let line = line_buf[..nl_pos].trim_end_matches('\r').to_string();
            line_buf.drain(..=nl_pos);

            if let Some(data) = line.strip_prefix("data:") {
                let payload = data.trim();
                if payload.is_empty() {
                    continue;
                }
                if payload == "[DONE]" {
                    flush_think_segments(&mut think_filter, &mut result, &tx).await;
                    finalize_openai_tools(&tool_acc, &mut result);
                    let _ = tx.send(LlmStreamChunk::Done).await;
                    return Ok(result);
                }
                if let Ok(parsed) = serde_json::from_str::<Value>(payload) {
                    process_openai_sse_json(
                        &parsed,
                        &mut think_filter,
                        &mut result,
                        &mut tool_acc,
                        &tx,
                    )
                    .await;
                }
            }
        }
    }

    if let Some(data) = line_buf.trim().strip_prefix("data:") {
        let payload = data.trim();
        if !payload.is_empty()
            && payload != "[DONE]"
            && let Ok(parsed) = serde_json::from_str::<Value>(payload)
        {
            process_openai_sse_json(&parsed, &mut think_filter, &mut result, &mut tool_acc, &tx)
                .await;
        }
    }
    flush_think_segments(&mut think_filter, &mut result, &tx).await;
    finalize_openai_tools(&tool_acc, &mut result);
    let _ = tx.send(LlmStreamChunk::Done).await;
    Ok(result)
}

fn finalize_openai_tools(acc: &BTreeMap<usize, OpenAiToolCallAcc>, result: &mut LlmStepResult) {
    result.tool_calls = acc
        .values()
        .filter(|t| !t.name.trim().is_empty())
        .map(|t| ToolCall {
            id: if t.id.is_empty() {
                format!("call_{}", &Uuid::new_v4().simple().to_string()[..12])
            } else {
                t.id.clone()
            },
            name: t.name.clone(),
            arguments: if t.arguments.trim().is_empty() {
                "{}".to_string()
            } else {
                t.arguments.clone()
            },
        })
        .collect();
}

async fn process_openai_sse_json(
    parsed: &Value,
    think_filter: &mut InlineThinkFilter,
    result: &mut LlmStepResult,
    tool_acc: &mut BTreeMap<usize, OpenAiToolCallAcc>,
    tx: &mpsc::Sender<LlmStreamChunk>,
) {
    if let Some(usage) = parsed.get("usage").and_then(Value::as_object) {
        let prompt = usage
            .get("prompt_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let completion = usage
            .get("completion_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let total = usage
            .get("total_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(prompt + completion);
        if total > 0 || prompt > 0 || completion > 0 {
            result.usage = LlmUsage {
                prompt_tokens: prompt,
                completion_tokens: completion,
                total_tokens: total,
            };
            let _ = tx.send(LlmStreamChunk::Usage(result.usage.clone())).await;
        }
    }

    let Some(choice) = parsed
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|c| c.first())
    else {
        return;
    };

    if let Some(fr) = choice.get("finish_reason").and_then(Value::as_str)
        && !fr.is_empty()
    {
        result.finish_reason = fr.to_string();
    }

    let Some(delta) = choice.get("delta") else {
        return;
    };

    if let Some(reasoning) = delta
        .get("reasoning_content")
        .or_else(|| delta.get("reasoning"))
        .and_then(Value::as_str)
        && !reasoning.is_empty()
    {
        result.reasoning_content.push_str(reasoning);
        let _ = tx
            .send(LlmStreamChunk::Thinking(reasoning.to_string()))
            .await;
    }

    if let Some(content) = delta.get("content").and_then(Value::as_str)
        && !content.is_empty()
    {
        for (kind, seg) in think_filter.feed(content) {
            if !seg.is_empty() {
                record_and_emit(kind, seg, result, tx).await;
            }
        }
    }

    if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
        for (pos, tc) in calls.iter().enumerate() {
            let idx = tc
                .get("index")
                .and_then(Value::as_u64)
                .map(|n| n as usize)
                .unwrap_or(pos);
            let entry = tool_acc.entry(idx).or_default();
            if let Some(id) = tc.get("id").and_then(Value::as_str)
                && !id.is_empty()
            {
                entry.id = id.to_string();
            }
            if let Some(func) = tc.get("function") {
                if let Some(name) = func.get("name").and_then(Value::as_str) {
                    entry.name.push_str(name);
                }
                if let Some(args) = func.get("arguments").and_then(Value::as_str) {
                    entry.arguments.push_str(args);
                }
            }
        }
    }
}

// ── 2. Anthropic Messages SSE ───────────────────────────────────────

fn anthropic_endpoint(base_url: &str) -> String {
    let trimmed = base_url.trim().trim_end_matches('/');
    if trimmed.ends_with("/messages") {
        trimmed.to_string()
    } else if trimmed.ends_with("/v1") {
        format!("{trimmed}/messages")
    } else {
        format!("{trimmed}/v1/messages")
    }
}

fn serialize_anthropic_messages(messages: &[ChatMessage]) -> (String, Vec<Value>) {
    let mut system_parts = Vec::new();
    let mut out = Vec::new();

    for m in messages {
        match m.role.as_str() {
            "system" => {
                if !m.content.trim().is_empty() {
                    system_parts.push(m.content.clone());
                }
            }
            "user" => {
                if !m.images.is_empty() {
                    let mut blocks = Vec::with_capacity(m.images.len() + 1);
                    for img in &m.images {
                        blocks.push(json!({
                            "type": "image",
                            "source": {
                                "type": "base64",
                                "media_type": img.mime_type,
                                "data": img.base64_data,
                            }
                        }));
                    }
                    if !m.content.is_empty() {
                        blocks.push(json!({ "type": "text", "text": m.content }));
                    }
                    out.push(json!({ "role": "user", "content": blocks }));
                } else {
                    out.push(json!({ "role": "user", "content": m.content }));
                }
            }
            "assistant" => {
                let mut blocks = Vec::new();
                if !m.content.is_empty() {
                    blocks.push(json!({ "type": "text", "text": m.content }));
                }
                if let Some(ref calls) = m.tool_calls {
                    for c in calls {
                        let input: Value = serde_json::from_str(&c.arguments)
                            .unwrap_or_else(|_| Value::Object(Map::new()));
                        blocks.push(json!({
                            "type": "tool_use",
                            "id": c.id,
                            "name": c.name,
                            "input": input,
                        }));
                    }
                }
                if blocks.is_empty() {
                    blocks.push(json!({ "type": "text", "text": "" }));
                }
                out.push(json!({ "role": "assistant", "content": blocks }));
            }
            "tool" => {
                let block = json!({
                    "type": "tool_result",
                    "tool_use_id": m.tool_call_id.clone().unwrap_or_default(),
                    "content": m.content,
                });
                // Coalesce consecutive tool_result blocks into a single user message as required by Anthropic.
                if let Some(last) = out.last_mut()
                    && last.get("role").and_then(Value::as_str) == Some("user")
                    && let Some(arr) = last.get_mut("content").and_then(Value::as_array_mut)
                    && arr
                        .first()
                        .and_then(|b| b.get("type"))
                        .and_then(Value::as_str)
                        == Some("tool_result")
                {
                    arr.push(block);
                } else {
                    out.push(json!({ "role": "user", "content": [block] }));
                }
            }
            _ => {}
        }
    }

    (system_parts.join("\n\n"), out)
}

struct AnthropicToolBlock {
    id: String,
    name: String,
    input_json: String,
}

async fn stream_anthropic_step(
    client: &reqwest::Client,
    profile: &ResolvedLlmProfile,
    messages: &[ChatMessage],
    tools: &[ToolSchema],
    cancel: CancellationToken,
    tx: mpsc::Sender<LlmStreamChunk>,
) -> Result<LlmStepResult, LlmError> {
    let url = anthropic_endpoint(&profile.base_url);
    let (system_prompt, encoded_msgs) = serialize_anthropic_messages(messages);

    let mut body = json!({
        "model": profile.model,
        "max_tokens": 8192,
        "messages": encoded_msgs,
        "stream": true,
    });
    if !system_prompt.is_empty()
        && let Some(obj) = body.as_object_mut()
    {
        obj.insert("system".to_string(), json!(system_prompt));
    }
    if !tools.is_empty()
        && let Some(obj) = body.as_object_mut()
    {
        let tool_defs: Vec<Value> = tools
            .iter()
            .map(|t| {
                json!({
                    "name": t.name,
                    "description": t.description,
                    "input_schema": t.parameters,
                })
            })
            .collect();
        obj.insert("tools".to_string(), Value::Array(tool_defs));
    }

    let mut req = client
        .post(&url)
        .header("x-api-key", profile.api_key.trim())
        .header("anthropic-version", "2023-06-01")
        .header("Accept", "text/event-stream")
        .json(&body);
    for (k, v) in &profile.extra_headers {
        req = req.header(k, v);
    }

    let resp = tokio::select! {
        () = cancel.cancelled() => return Err(LlmError::Cancelled),
        res = req.send() => res?,
    };
    let status = resp.status();
    if !status.is_success() {
        let err_body = resp.text().await.unwrap_or_default();
        return Err(LlmError::ProviderStatus {
            status: status.as_u16(),
            body: err_body.chars().take(1024).collect(),
        });
    }

    let mut byte_stream = resp.bytes_stream();
    let mut line_buf = String::new();
    let mut think_filter = InlineThinkFilter::new();
    let mut result = LlmStepResult::default();
    let mut tool_blocks: BTreeMap<usize, AnthropicToolBlock> = BTreeMap::new();

    let idle_timeout = sse_idle_timeout();
    loop {
        let next_chunk = tokio::select! {
            () = cancel.cancelled() => return Err(LlmError::Cancelled),
            res = tokio::time::timeout(idle_timeout, byte_stream.next()) => match res {
                Ok(chunk) => chunk,
                Err(_) => return Err(LlmError::StreamTimeout(idle_timeout.as_secs())),
            },
        };
        let Some(chunk_res) = next_chunk else {
            break;
        };
        let bytes = chunk_res?;
        line_buf.push_str(&String::from_utf8_lossy(&bytes));

        while let Some(nl_pos) = line_buf.find('\n') {
            let line = line_buf[..nl_pos].trim_end_matches('\r').to_string();
            line_buf.drain(..=nl_pos);

            if let Some(data) = line.strip_prefix("data:") {
                let payload = data.trim();
                if payload.is_empty() {
                    continue;
                }
                let Ok(parsed) = serde_json::from_str::<Value>(payload) else {
                    continue;
                };
                let ev_type = parsed.get("type").and_then(Value::as_str).unwrap_or("");
                match ev_type {
                    "message_start" => {
                        if let Some(u) = parsed
                            .get("message")
                            .and_then(|m| m.get("usage"))
                            .and_then(Value::as_object)
                        {
                            result.usage.prompt_tokens =
                                u.get("input_tokens").and_then(Value::as_u64).unwrap_or(0);
                        }
                    }
                    "content_block_start" => {
                        let idx = parsed.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                        if let Some(cb) = parsed.get("content_block")
                            && cb.get("type").and_then(Value::as_str) == Some("tool_use")
                        {
                            let id = cb
                                .get("id")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_string();
                            let name = cb
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_string();
                            tool_blocks.insert(
                                idx,
                                AnthropicToolBlock {
                                    id,
                                    name,
                                    input_json: String::new(),
                                },
                            );
                        }
                    }
                    "content_block_delta" => {
                        let idx = parsed.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                        if let Some(delta) = parsed.get("delta") {
                            match delta.get("type").and_then(Value::as_str).unwrap_or("") {
                                "thinking_delta" => {
                                    if let Some(t) = delta.get("thinking").and_then(Value::as_str)
                                        && !t.is_empty()
                                    {
                                        result.reasoning_content.push_str(t);
                                        let _ =
                                            tx.send(LlmStreamChunk::Thinking(t.to_string())).await;
                                    }
                                }
                                "text_delta" => {
                                    if let Some(t) = delta.get("text").and_then(Value::as_str)
                                        && !t.is_empty()
                                    {
                                        for (kind, seg) in think_filter.feed(t) {
                                            if !seg.is_empty() {
                                                record_and_emit(kind, seg, &mut result, &tx).await;
                                            }
                                        }
                                    }
                                }
                                "input_json_delta" => {
                                    if let Some(part) =
                                        delta.get("partial_json").and_then(Value::as_str)
                                        && let Some(blk) = tool_blocks.get_mut(&idx)
                                    {
                                        blk.input_json.push_str(part);
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    "message_delta" => {
                        if let Some(sr) = parsed
                            .get("delta")
                            .and_then(|d| d.get("stop_reason"))
                            .and_then(Value::as_str)
                        {
                            result.finish_reason = sr.to_string();
                        }
                        if let Some(u) = parsed.get("usage").and_then(Value::as_object) {
                            let out_tok =
                                u.get("output_tokens").and_then(Value::as_u64).unwrap_or(0);
                            result.usage.completion_tokens = out_tok;
                            result.usage.total_tokens =
                                result.usage.prompt_tokens + result.usage.completion_tokens;
                            let _ = tx.send(LlmStreamChunk::Usage(result.usage.clone())).await;
                        }
                    }
                    "message_stop" => {
                        break;
                    }
                    _ => {}
                }
            }
        }
    }

    flush_think_segments(&mut think_filter, &mut result, &tx).await;
    result.tool_calls = tool_blocks
        .into_values()
        .filter(|b| !b.name.is_empty())
        .map(|b| ToolCall {
            id: if b.id.is_empty() {
                format!("toolu_{}", &Uuid::new_v4().simple().to_string()[..12])
            } else {
                b.id
            },
            name: b.name,
            arguments: if b.input_json.trim().is_empty() {
                "{}".to_string()
            } else {
                b.input_json
            },
        })
        .collect();
    let _ = tx.send(LlmStreamChunk::Done).await;
    Ok(result)
}

// ── 3. Google Gemini Native SSE ─────────────────────────────────────

fn gemini_endpoint(base_url: &str, model: &str) -> String {
    let trimmed = base_url.trim().trim_end_matches('/');
    if trimmed.contains(":streamGenerateContent") {
        if trimmed.contains("alt=sse") {
            trimmed.to_string()
        } else {
            format!("{trimmed}?alt=sse")
        }
    } else if trimmed.ends_with("/models") {
        format!("{trimmed}/{model}:streamGenerateContent?alt=sse")
    } else if trimmed.ends_with("/v1beta") || trimmed.ends_with("/v1") {
        format!("{trimmed}/models/{model}:streamGenerateContent?alt=sse")
    } else {
        format!("{trimmed}/v1beta/models/{model}:streamGenerateContent?alt=sse")
    }
}

fn serialize_gemini_payload(messages: &[ChatMessage], tools: &[ToolSchema]) -> Value {
    let mut system_parts = Vec::new();
    let mut contents = Vec::new();

    for m in messages {
        match m.role.as_str() {
            "system" => {
                if !m.content.trim().is_empty() {
                    system_parts.push(json!({ "text": m.content }));
                }
            }
            "user" => {
                let mut parts = Vec::with_capacity(m.images.len() + 1);
                for img in &m.images {
                    parts.push(json!({
                        "inlineData": {
                            "mimeType": img.mime_type,
                            "data": img.base64_data,
                        }
                    }));
                }
                if !m.content.is_empty() || parts.is_empty() {
                    parts.push(json!({ "text": m.content }));
                }
                contents.push(json!({
                    "role": "user",
                    "parts": parts
                }));
            }
            "assistant" => {
                let mut parts = Vec::new();
                if !m.content.is_empty() {
                    parts.push(json!({ "text": m.content }));
                }
                if let Some(ref calls) = m.tool_calls {
                    for c in calls {
                        let args: Value = serde_json::from_str(&c.arguments)
                            .unwrap_or_else(|_| Value::Object(Map::new()));
                        parts.push(json!({
                            "functionCall": {
                                "name": c.name,
                                "args": args,
                            }
                        }));
                    }
                }
                if !parts.is_empty() {
                    contents.push(json!({ "role": "model", "parts": parts }));
                }
            }
            "tool" => {
                let resp_part = json!({
                    "functionResponse": {
                        "name": m.name.clone().unwrap_or_else(|| "tool".to_string()),
                        "response": { "result": m.content },
                    }
                });
                contents.push(json!({ "role": "user", "parts": [resp_part] }));
            }
            _ => {}
        }
    }

    let mut body = json!({ "contents": contents });
    if !system_parts.is_empty()
        && let Some(obj) = body.as_object_mut()
    {
        obj.insert(
            "systemInstruction".to_string(),
            json!({ "parts": system_parts }),
        );
    }
    if !tools.is_empty()
        && let Some(obj) = body.as_object_mut()
    {
        let decls: Vec<Value> = tools
            .iter()
            .map(|t| {
                json!({
                    "name": t.name,
                    "description": t.description,
                    "parameters": t.parameters,
                })
            })
            .collect();
        obj.insert(
            "tools".to_string(),
            json!([{ "functionDeclarations": decls }]),
        );
    }
    body
}

async fn stream_gemini_step(
    client: &reqwest::Client,
    profile: &ResolvedLlmProfile,
    messages: &[ChatMessage],
    tools: &[ToolSchema],
    cancel: CancellationToken,
    tx: mpsc::Sender<LlmStreamChunk>,
) -> Result<LlmStepResult, LlmError> {
    let url = gemini_endpoint(&profile.base_url, &profile.model);
    let body = serialize_gemini_payload(messages, tools);

    let mut req = client
        .post(&url)
        .header("x-goog-api-key", profile.api_key.trim())
        .header("Accept", "text/event-stream")
        .json(&body);
    for (k, v) in &profile.extra_headers {
        req = req.header(k, v);
    }

    let resp = tokio::select! {
        () = cancel.cancelled() => return Err(LlmError::Cancelled),
        res = req.send() => res?,
    };
    let status = resp.status();
    if !status.is_success() {
        let err_body = resp.text().await.unwrap_or_default();
        return Err(LlmError::ProviderStatus {
            status: status.as_u16(),
            body: err_body.chars().take(1024).collect(),
        });
    }

    let mut byte_stream = resp.bytes_stream();
    let mut line_buf = String::new();
    let mut think_filter = InlineThinkFilter::new();
    let mut result = LlmStepResult::default();

    let idle_timeout = sse_idle_timeout();
    loop {
        let next_chunk = tokio::select! {
            () = cancel.cancelled() => return Err(LlmError::Cancelled),
            res = tokio::time::timeout(idle_timeout, byte_stream.next()) => match res {
                Ok(chunk) => chunk,
                Err(_) => return Err(LlmError::StreamTimeout(idle_timeout.as_secs())),
            },
        };
        let Some(chunk_res) = next_chunk else {
            break;
        };
        let bytes = chunk_res?;
        line_buf.push_str(&String::from_utf8_lossy(&bytes));

        while let Some(nl_pos) = line_buf.find('\n') {
            let line = line_buf[..nl_pos].trim_end_matches('\r').to_string();
            line_buf.drain(..=nl_pos);

            if let Some(data) = line.strip_prefix("data:") {
                let payload = data.trim();
                if payload.is_empty() {
                    continue;
                }
                let Ok(parsed) = serde_json::from_str::<Value>(payload) else {
                    continue;
                };
                if let Some(u) = parsed.get("usageMetadata").and_then(Value::as_object) {
                    let prompt = u
                        .get("promptTokenCount")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    let completion = u
                        .get("candidatesTokenCount")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    let total = u
                        .get("totalTokenCount")
                        .and_then(Value::as_u64)
                        .unwrap_or(prompt + completion);
                    if total > 0 || prompt > 0 || completion > 0 {
                        result.usage = LlmUsage {
                            prompt_tokens: prompt,
                            completion_tokens: completion,
                            total_tokens: total,
                        };
                        let _ = tx.send(LlmStreamChunk::Usage(result.usage.clone())).await;
                    }
                }
                if let Some(cand) = parsed
                    .get("candidates")
                    .and_then(Value::as_array)
                    .and_then(|c| c.first())
                {
                    if let Some(fr) = cand.get("finishReason").and_then(Value::as_str)
                        && !fr.is_empty()
                    {
                        result.finish_reason = fr.to_ascii_lowercase();
                    }
                    if let Some(parts) = cand
                        .get("content")
                        .and_then(|c| c.get("parts"))
                        .and_then(Value::as_array)
                    {
                        for part in parts {
                            let is_thought = part
                                .get("thought")
                                .and_then(Value::as_bool)
                                .unwrap_or(false);
                            if let Some(text) = part.get("text").and_then(Value::as_str)
                                && !text.is_empty()
                            {
                                if is_thought {
                                    result.reasoning_content.push_str(text);
                                    let _ =
                                        tx.send(LlmStreamChunk::Thinking(text.to_string())).await;
                                } else {
                                    for (kind, seg) in think_filter.feed(text) {
                                        if !seg.is_empty() {
                                            record_and_emit(kind, seg, &mut result, &tx).await;
                                        }
                                    }
                                }
                            }
                            if let Some(fc) = part.get("functionCall")
                                && let Some(name) = fc.get("name").and_then(Value::as_str)
                            {
                                let args = fc
                                    .get("args")
                                    .map(|v| v.to_string())
                                    .unwrap_or_else(|| "{}".to_string());
                                result.tool_calls.push(ToolCall {
                                    id: format!(
                                        "gcall_{}",
                                        &Uuid::new_v4().simple().to_string()[..10]
                                    ),
                                    name: name.to_string(),
                                    arguments: args,
                                });
                            }
                        }
                    }
                }
            }
        }
    }

    flush_think_segments(&mut think_filter, &mut result, &tx).await;
    let _ = tx.send(LlmStreamChunk::Done).await;
    Ok(result)
}

async fn record_and_emit(
    kind: ThinkSegmentKind,
    text: String,
    result: &mut LlmStepResult,
    tx: &mpsc::Sender<LlmStreamChunk>,
) {
    match kind {
        ThinkSegmentKind::Content => {
            result.content.push_str(&text);
            let _ = tx.send(LlmStreamChunk::Content(text)).await;
        }
        ThinkSegmentKind::Thinking => {
            result.reasoning_content.push_str(&text);
            let _ = tx.send(LlmStreamChunk::Thinking(text)).await;
        }
    }
}

async fn flush_think_segments(
    think_filter: &mut InlineThinkFilter,
    result: &mut LlmStepResult,
    tx: &mpsc::Sender<LlmStreamChunk>,
) {
    for (kind, seg) in think_filter.flush() {
        if !seg.is_empty() {
            record_and_emit(kind, seg, result, tx).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::convert::Infallible;

    use axum::Router;
    use axum::response::sse::{Event, Sse};
    use axum::routing::post;
    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn streams_anthropic_thinking_text_and_tool_use() {
        let app = Router::new().route(
            "/v1/messages",
            post(|| async {
                let events = vec![
                    Ok::<Event, Infallible>(Event::default().data(
                        r#"{"type":"message_start","message":{"usage":{"input_tokens":15}}}"#,
                    )),
                    Ok(Event::default().data(
                        r#"{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"analyze"}}"#,
                    )),
                    Ok(Event::default().data(
                        r#"{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"Hi Claude!"}}"#,
                    )),
                    Ok(Event::default().data(
                        r#"{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_1","name":"reason"}}"#,
                    )),
                    Ok(Event::default().data(
                        r#"{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"query\":\"x+1\"}"}}"#,
                    )),
                    Ok(Event::default().data(
                        r#"{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":9}}"#,
                    )),
                    Ok(Event::default().data(r#"{"type":"message_stop"}"#)),
                ];
                Sse::new(futures_util::stream::iter(events))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let profile = ResolvedLlmProfile {
            binding: "anthropic".to_string(),
            api_format: "anthropic".to_string(),
            base_url: format!("http://{addr}"),
            api_key: "sk-ant-mock".to_string(),
            model: "claude-sonnet-4".to_string(),
            extra_headers: HashMap::new(),
        };
        let (tx, mut rx) = mpsc::channel(32);
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let step = stream_llm_step(
            &client,
            &profile,
            &[ChatMessage::user("hi")],
            &[],
            CancellationToken::new(),
            tx,
        )
        .await
        .unwrap();
        while rx.recv().await.is_some() {}

        assert_eq!(step.reasoning_content, "analyze");
        assert_eq!(step.content, "Hi Claude!");
        assert_eq!(step.usage.total_tokens, 24);
        assert_eq!(step.tool_calls.len(), 1);
        assert_eq!(step.tool_calls[0].id, "toolu_1");
        assert_eq!(step.tool_calls[0].name, "reason");
        assert_eq!(step.tool_calls[0].arguments, r#"{"query":"x+1"}"#);
    }

    #[tokio::test]
    async fn streams_gemini_thought_text_and_function_call() {
        let app = Router::new().route(
            "/v1beta/models/{model_action}",
            post(|| async {
                let events = vec![
                    Ok::<Event, Infallible>(Event::default().data(
                        r#"{"candidates":[{"content":{"parts":[{"text":"step1","thought":true},{"text":"Gemini ok"}]}}]}"#,
                    )),
                    Ok(Event::default().data(
                        r#"{"candidates":[{"finishReason":"STOP","content":{"parts":[{"functionCall":{"name":"paper_search","args":{"query":"attention"}}}]}}],"usageMetadata":{"promptTokenCount":7,"candidatesTokenCount":5,"totalTokenCount":12}}"#,
                    )),
                ];
                Sse::new(futures_util::stream::iter(events))
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let profile = ResolvedLlmProfile {
            binding: "gemini".to_string(),
            api_format: "gemini".to_string(),
            base_url: format!("http://{addr}"),
            api_key: "AIza-mock".to_string(),
            model: "gemini-2.5-flash".to_string(),
            extra_headers: HashMap::new(),
        };
        let (tx, mut rx) = mpsc::channel(32);
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let step = stream_llm_step(
            &client,
            &profile,
            &[ChatMessage::user("search")],
            &[],
            CancellationToken::new(),
            tx,
        )
        .await
        .unwrap();
        while rx.recv().await.is_some() {}

        assert_eq!(step.reasoning_content, "step1");
        assert_eq!(step.content, "Gemini ok");
        assert_eq!(step.usage.total_tokens, 12);
        assert_eq!(step.tool_calls.len(), 1);
        assert_eq!(step.tool_calls[0].name, "paper_search");
    }

    #[test]
    fn serializes_multimodal_images_for_openai_anthropic_and_gemini() {
        let img = ImageAttachment {
            mime_type: "image/png".to_string(),
            base64_data: "iVBORw0KGgo=".to_string(),
        };
        let msgs = vec![
            ChatMessage::system("You are a math tutor."),
            ChatMessage::user_with_images("Solve problem 3", vec![img]),
        ];

        // OpenAI format
        let oa = serialize_openai_messages(&msgs);
        let oa_parts = oa[1]["content"].as_array().expect("openai content array");
        assert_eq!(oa_parts.len(), 2);
        assert_eq!(oa_parts[0]["type"], "text");
        assert_eq!(oa_parts[0]["text"], "Solve problem 3");
        assert_eq!(oa_parts[1]["type"], "image_url");
        assert_eq!(
            oa_parts[1]["image_url"]["url"],
            "data:image/png;base64,iVBORw0KGgo="
        );

        // Anthropic format
        let (sys, ant) = serialize_anthropic_messages(&msgs);
        assert_eq!(sys, "You are a math tutor.");
        let ant_blocks = ant[0]["content"]
            .as_array()
            .expect("anthropic content array");
        assert_eq!(ant_blocks.len(), 2);
        assert_eq!(ant_blocks[0]["type"], "image");
        assert_eq!(ant_blocks[0]["source"]["media_type"], "image/png");
        assert_eq!(ant_blocks[0]["source"]["data"], "iVBORw0KGgo=");
        assert_eq!(ant_blocks[1]["type"], "text");

        // Gemini format
        let gem = serialize_gemini_payload(&msgs, &[]);
        let gem_parts = gem["contents"][0]["parts"]
            .as_array()
            .expect("gemini parts array");
        assert_eq!(gem_parts.len(), 2);
        assert_eq!(gem_parts[0]["inlineData"]["mimeType"], "image/png");
        assert_eq!(gem_parts[0]["inlineData"]["data"], "iVBORw0KGgo=");
        assert_eq!(gem_parts[1]["text"], "Solve problem 3");
    }
}
