//! Unified message routing, allowlist enforcement, built-in commands, Markdown/LaTeX-safe
//! chunk splitting, and throttled streaming response delivery (`Phase 1`).

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::sync::mpsc;

use crate::PartnerError;
use crate::adapter::{BoxFuture, ChannelAdapter};
use crate::protocol::{
    InboundMessage, MessageContent, MessageReceipt, OutboundMessage, OutboundReply,
};

/// Built-in slash commands intercepted before calling the Partner LLM agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuiltInCommand {
    Help,
    NewSession,
    Reset,
    Stop,
    Status,
    Soul,
    Kb,
    Ingest,
    Voice,
    WhoAmI,
}

impl BuiltInCommand {
    /// Human-readable default response when an orchestrator does not supply a custom override.
    pub fn default_reply(&self, partner_id: &str, session_key: &str, channel_id: &str) -> String {
        match self {
            Self::Help => [
                "Available Partner commands:",
                "/help           - Show this command list",
                "/new            - Start a new conversation session",
                "/reset          - Reset current session context",
                "/status         - Inspect partner runtime and channel status",
                "/soul           - Inspect active partner persona summary",
                "/kb [name]      - View or switch active Knowledge Base for this chat",
                "/ingest [kb]    - Confirm importing pending file/article into Knowledge Base",
                "/voice [mode]   - Switch voice reply mode (off | match_voice | always)",
                "/whoami         - Show your exact sender ID for allowlist setup",
                "/stop           - Stop the current active generation",
            ]
            .join("\n"),
            Self::NewSession => format!(
                "Started a fresh session for partner `{partner_id}` on `{channel_id}` ({session_key})."
            ),
            Self::Reset => {
                format!("Session context reset for partner `{partner_id}` ({session_key}).")
            }
            Self::Stop => format!(
                "Cancelled any in-flight response for partner `{partner_id}` ({session_key})."
            ),
            Self::Status => format!(
                "Partner `{partner_id}` is running on channel `{channel_id}` (session `{session_key}`)."
            ),
            Self::Soul => format!("Partner `{partner_id}` persona is active on `{channel_id}`."),
            Self::Kb => format!(
                "Use `/kb <name>` to bind a Knowledge Base for `{partner_id}` ({session_key})."
            ),
            Self::Ingest => "No pending document or article awaiting Knowledge Base import.".into(),
            Self::Voice => {
                "Use `/voice off`, `/voice match_voice`, or `/voice always` to configure voice replies."
                    .into()
            }
            Self::WhoAmI => format!("Channel `{channel_id}` session `{session_key}`."),
        }
    }
}

/// Parse built-in slash commands such as `/help`, `/new`, `/kb`, `/ingest`, `/voice`, `/whoami`.
pub fn parse_builtin_command(text: &str) -> Option<BuiltInCommand> {
    let trimmed = text.trim();
    if !trimmed.starts_with('/') {
        return None;
    }
    let first_token = trimmed.split_whitespace().next()?;
    let cmd = first_token
        .split('@')
        .next()
        .unwrap_or(first_token)
        .to_ascii_lowercase();
    match cmd.as_str() {
        "/help" => Some(BuiltInCommand::Help),
        "/new" => Some(BuiltInCommand::NewSession),
        "/reset" => Some(BuiltInCommand::Reset),
        "/stop" => Some(BuiltInCommand::Stop),
        "/status" => Some(BuiltInCommand::Status),
        "/soul" => Some(BuiltInCommand::Soul),
        "/kb" => Some(BuiltInCommand::Kb),
        "/ingest" => Some(BuiltInCommand::Ingest),
        "/voice" => Some(BuiltInCommand::Voice),
        "/whoami" => Some(BuiltInCommand::WhoAmI),
        _ => None,
    }
}

/// Enforce channel-level `allow_from` sender allowlists.
///
/// An empty allowlist or `"*"` permits all senders.
pub fn is_sender_allowed(allow_from: &[String], sender_id: &str) -> bool {
    if allow_from.is_empty() {
        return true;
    }
    let target = sender_id.trim();
    allow_from.iter().any(|entry| {
        let e = entry.trim();
        e == "*" || (!target.is_empty() && e.eq_ignore_ascii_case(target))
    })
}

/// Split long text into chunks that respect `max_chars` (Unicode scalar count) while preserving:
/// - UTF-8 character boundaries
/// - Markdown fenced code blocks (```` ``` ````) — prefers keeping blocks intact, and cleanly
///   closes/reopens fences if a single code block exceeds `max_chars`
/// - LaTeX display math blocks (`$$...$$`) — avoids splitting inside display formulas whenever possible
/// - Paragraph (`\n\n`), line (`\n`), and sentence boundaries
pub fn split_message_safe(text: &str, max_chars: usize) -> Vec<String> {
    if text.is_empty() {
        return Vec::new();
    }
    let limit = max_chars.max(16);
    if text.chars().count() <= limit {
        return vec![text.to_string()];
    }

    let mut chunks = Vec::new();
    let mut remaining = text;
    let mut carry_fence: Option<String> = None;

    while !remaining.is_empty() {
        let prefix = match &carry_fence {
            Some(fence) => format!("{fence}\n"),
            None => String::new(),
        };
        let prefix_chars = prefix.chars().count();
        let budget = limit.saturating_sub(prefix_chars).max(8);

        if remaining.chars().count() <= budget {
            chunks.push(format!("{prefix}{remaining}"));
            break;
        }

        let max_byte = nth_char_byte_idx(remaining, budget);
        let window = &remaining[..max_byte];

        // Track block state across lines inside `window`.
        let mut in_fence: Option<(String, usize)> = carry_fence.clone().map(|f| (f, 0));
        let mut in_math: Option<usize> = None;
        let mut last_safe_para: Option<usize> = None;
        let mut last_safe_line: Option<usize> = None;
        let mut last_any_line: Option<usize> = None;

        let mut offset = 0usize;
        for line in window.split_inclusive('\n') {
            let line_start = offset;
            offset += line.len();
            let trimmed = line.trim();

            if let Some((ref _fence_hdr, _start)) = in_fence {
                if trimmed.starts_with("```") {
                    in_fence = None;
                    if line.ends_with('\n') {
                        last_safe_line = Some(offset);
                    }
                }
            } else if trimmed.starts_with("```") {
                in_fence = Some((trimmed.to_string(), line_start));
            } else {
                // Track $$ display math toggles (single-line `$$x$$` toggles twice -> stays closed).
                let dd_count = line.matches("$$").count();
                if dd_count % 2 == 1 {
                    if in_math.is_some() {
                        in_math = None;
                    } else {
                        in_math = Some(line_start);
                    }
                }
                if in_math.is_none() && line.ends_with('\n') {
                    last_safe_line = Some(offset);
                    if trimmed.is_empty() {
                        last_safe_para = Some(offset);
                    }
                }
            }

            if line.ends_with('\n') {
                last_any_line = Some(offset);
            }
        }

        // Decide optimal split point and whether a code fence must be closed & reopened.
        let mut next_carry_fence: Option<String> = None;
        let mut append_closing_fence = false;
        let cut: usize;

        if let Some(math_start) = in_math
            && math_start > 0
        {
            // Keep the display math block intact by breaking right before it starts.
            cut = math_start;
        } else if let Some((ref fence_hdr, fence_start)) = in_fence {
            if fence_start > 0 && carry_fence.is_none() {
                // Keep the fenced code block together in the next chunk when possible.
                cut = fence_start;
            } else {
                // Single code block exceeds `limit`: reserve space for `\n``` ` closing fence.
                let close_budget = budget.saturating_sub(4).max(4);
                let close_max_byte = nth_char_byte_idx(remaining, close_budget);
                let inner_win = &remaining[..close_max_byte];
                cut = inner_win
                    .rfind('\n')
                    .map(|idx| idx + 1)
                    .filter(|&c| c > 0)
                    .unwrap_or(close_max_byte);
                append_closing_fence = true;
                next_carry_fence = Some(fence_hdr.clone());
            }
        } else if let Some(p) = last_safe_para
            && p > 0
        {
            cut = p;
        } else if let Some(l) = last_safe_line
            && l > 0
        {
            cut = l;
        } else if let Some(l) = last_any_line
            && l > 0
        {
            cut = l;
        } else {
            // Single long line without newlines: prefer sentence punctuation, then space, then hard cut.
            cut = find_inline_break(window).unwrap_or(max_byte);
        }

        let safe_cut = if cut == 0 { max_byte.max(1) } else { cut };
        let piece = &remaining[..safe_cut];
        let mut chunk = if append_closing_fence {
            let body = piece.trim_end_matches('\n');
            format!("{prefix}{body}\n```")
        } else {
            format!("{prefix}{}", piece.trim_end_matches('\n'))
        };
        if chunk.is_empty() && !piece.is_empty() {
            chunk = format!("{prefix}{piece}");
        }
        chunks.push(chunk);

        let rest = &remaining[safe_cut..];
        remaining = if next_carry_fence.is_some() {
            rest.strip_prefix('\n').unwrap_or(rest)
        } else {
            rest.trim_start_matches('\n')
        };
        carry_fence = next_carry_fence;
    }

    chunks
}

fn nth_char_byte_idx(s: &str, max_chars: usize) -> usize {
    s.char_indices()
        .nth(max_chars)
        .map(|(idx, _)| idx)
        .unwrap_or(s.len())
}

fn find_inline_break(window: &str) -> Option<usize> {
    // Prefer sentence-ending punctuation in the second half of the window.
    let half = window.len() / 2;
    let mut best_sent = None;
    for (idx, ch) in window.char_indices() {
        if idx < half {
            continue;
        }
        if matches!(ch, '。' | '！' | '？' | '.' | '!' | '?' | '；' | ';') {
            best_sent = Some(idx + ch.len_utf8());
        }
    }
    if best_sent.is_some() {
        return best_sent;
    }
    // Fall back to whitespace boundary.
    window
        .char_indices()
        .rev()
        .find(|(_, c)| c.is_whitespace())
        .map(|(idx, c)| idx + c.len_utf8())
        .filter(|&pos| pos > 0)
}

/// Callback implemented by the host Partner runtime to turn an `InboundMessage` into an AI reply.
pub trait OrchestratorCallback: Send + Sync {
    /// Generate the partner reply for a regular inbound message.
    fn handle_inbound(&self, msg: InboundMessage) -> BoxFuture<'_, Result<String, PartnerError>>;

    /// Rich reply hook supporting optional outbound attachments (e.g. synthesized TTS voice note
    /// or exported study file). Defaults to wrapping `handle_inbound`.
    fn handle_inbound_rich(
        &self,
        msg: InboundMessage,
    ) -> BoxFuture<'_, Result<OutboundReply, PartnerError>> {
        Box::pin(async move { self.handle_inbound(msg).await.map(OutboundReply::text) })
    }

    /// Optional override for built-in slash commands (`/help`, `/new`, `/status`, `/soul`, etc.).
    fn handle_command(
        &self,
        _cmd: BuiltInCommand,
        _msg: &InboundMessage,
    ) -> BoxFuture<'_, Option<String>> {
        Box::pin(async { None })
    }

    /// Optional hook invoked after a reply has been generated (e.g. persist turn history).
    fn on_turn_completed(&self, _msg: &InboundMessage, _reply: &str) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

/// Routes full or streaming responses to any `ChannelAdapter`, adapting chunk sizes, retries,
/// and throttled `edit_message` streaming to `adapter.capabilities()`.
pub struct StreamingResponseRouter;

impl StreamingResponseRouter {
    /// Deliver complete text with safe Markdown/LaTeX chunking and exponential retry backoff.
    pub async fn deliver_text(
        adapter: &Arc<dyn ChannelAdapter>,
        conversation_id: &str,
        reply_to: Option<String>,
        thread_id: Option<String>,
        text: &str,
        max_retries: u32,
        retry_base_ms: u64,
    ) -> Result<Vec<MessageReceipt>, (u32, PartnerError)> {
        let caps = adapter.capabilities();
        let chunks = split_message_safe(text, caps.max_text_len);
        if chunks.is_empty() {
            return Ok(Vec::new());
        }

        let mut receipts = Vec::with_capacity(chunks.len());
        let attempts_limit = max_retries.max(1);
        for (idx, chunk) in chunks.into_iter().enumerate() {
            let msg = OutboundMessage {
                channel_id: adapter.channel_type().to_string(),
                account_id: adapter.account_id().to_string(),
                conversation_id: conversation_id.to_string(),
                reply_to: if idx == 0 { reply_to.clone() } else { None },
                thread_id: thread_id.clone(),
                content: MessageContent::text(chunk),
                metadata: json!({ "chunk_index": idx }),
            };

            let mut attempt = 0u32;
            loop {
                attempt += 1;
                match adapter.send(msg.clone()).await {
                    Ok(receipt) => {
                        receipts.push(receipt);
                        break;
                    }
                    Err(err) => {
                        if attempt >= attempts_limit {
                            return Err((attempt, err));
                        }
                        let delay_ms = retry_base_ms
                            .saturating_mul(1u64 << (attempt - 1).min(5))
                            .min(5_000);
                        if delay_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                        }
                    }
                }
            }
        }
        Ok(receipts)
    }

    /// Deliver a stream of text deltas.
    ///
    /// - On channels with `capabilities.streaming && capabilities.edit_message`, sends an initial
    ///   message and throttles `edit_message` updates at `stream_edit_interval_ms`.
    /// - Automatically falls back to buffered `deliver_text` on non-streaming channels, message
    ///   length overflow, or platform edit errors.
    pub async fn deliver_stream(
        adapter: &Arc<dyn ChannelAdapter>,
        conversation_id: &str,
        reply_to: Option<String>,
        thread_id: Option<String>,
        mut delta_rx: mpsc::Receiver<String>,
        max_retries: u32,
        retry_base_ms: u64,
    ) -> Result<Vec<MessageReceipt>, (u32, PartnerError)> {
        let caps = adapter.capabilities();
        if !caps.streaming || !caps.edit_message {
            let mut full = String::new();
            while let Some(delta) = delta_rx.recv().await {
                full.push_str(&delta);
            }
            return Self::deliver_text(
                adapter,
                conversation_id,
                reply_to,
                thread_id,
                &full,
                max_retries,
                retry_base_ms,
            )
            .await;
        }

        let edit_interval = Duration::from_millis(caps.stream_edit_interval_ms.max(20));
        let mut accumulated = String::new();
        let mut first_receipt: Option<MessageReceipt> = None;
        let mut last_flushed_len = 0usize;
        let mut last_edit_at = Instant::now()
            .checked_sub(edit_interval)
            .unwrap_or_else(Instant::now);
        let mut degraded = false;

        while let Some(delta) = delta_rx.recv().await {
            accumulated.push_str(&delta);
            if degraded {
                continue;
            }
            if first_receipt.is_none() {
                if accumulated.trim().is_empty() {
                    continue;
                }
                if accumulated.chars().count() > caps.max_text_len {
                    degraded = true;
                    continue;
                }
                let initial = OutboundMessage {
                    channel_id: adapter.channel_type().to_string(),
                    account_id: adapter.account_id().to_string(),
                    conversation_id: conversation_id.to_string(),
                    reply_to: reply_to.clone(),
                    thread_id: thread_id.clone(),
                    content: MessageContent::text(accumulated.clone()),
                    metadata: json!({ "streaming": true }),
                };
                match adapter.send(initial).await {
                    Ok(receipt) => {
                        first_receipt = Some(receipt);
                        last_flushed_len = accumulated.len();
                        last_edit_at = Instant::now();
                    }
                    Err(_) => {
                        degraded = true;
                    }
                }
            } else if let Some(ref receipt) = first_receipt {
                if accumulated.chars().count() > caps.max_text_len {
                    degraded = true;
                } else if last_edit_at.elapsed() >= edit_interval
                    && accumulated.len() > last_flushed_len
                {
                    if adapter.edit_message(receipt, &accumulated).await.is_ok() {
                        last_flushed_len = accumulated.len();
                        last_edit_at = Instant::now();
                    } else {
                        degraded = true;
                    }
                }
            }
        }

        if accumulated.trim().is_empty() {
            return Ok(first_receipt.into_iter().collect());
        }

        if !degraded {
            if let Some(receipt) = first_receipt {
                if accumulated.len() != last_flushed_len
                    && adapter.edit_message(&receipt, &accumulated).await.is_err()
                {
                    return Self::deliver_text(
                        adapter,
                        conversation_id,
                        None,
                        thread_id,
                        &accumulated,
                        max_retries,
                        retry_base_ms,
                    )
                    .await;
                }
                return Ok(vec![receipt]);
            }
            return Self::deliver_text(
                adapter,
                conversation_id,
                reply_to,
                thread_id,
                &accumulated,
                max_retries,
                retry_base_ms,
            )
            .await;
        }

        // Degraded path (overflow or edit error): split safely across messages.
        let chunks = split_message_safe(&accumulated, caps.max_text_len);
        if let Some(receipt) = first_receipt {
            let mut all_receipts = vec![receipt.clone()];
            if let Some(first_chunk) = chunks.first() {
                let _ = adapter.edit_message(&receipt, first_chunk).await;
            }
            for chunk in chunks.into_iter().skip(1) {
                let extra = Self::deliver_text(
                    adapter,
                    conversation_id,
                    None,
                    thread_id.clone(),
                    &chunk,
                    max_retries,
                    retry_base_ms,
                )
                .await?;
                all_receipts.extend(extra);
            }
            Ok(all_receipts)
        } else {
            Self::deliver_text(
                adapter,
                conversation_id,
                reply_to,
                thread_id,
                &accumulated,
                max_retries,
                retry_base_ms,
            )
            .await
        }
    }
}
