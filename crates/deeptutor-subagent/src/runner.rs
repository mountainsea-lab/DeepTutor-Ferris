//! Headless `tokio::process` streaming-json runner for Claude Code, Codex, and Grok CLI.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

use crate::SubagentError;
use crate::vt100::render_vt100_plain_text;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SubagentEventKind {
    Text,
    Tool,
    ToolResult,
    Log,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubagentEvent {
    pub kind: SubagentEventKind,
    pub text: String,
    pub tool_name: Option<String>,
    pub session_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SubagentRunResult {
    pub success: bool,
    pub text: String,
    pub session_id: String,
    pub events: Vec<SubagentEvent>,
}

/// Parse one JSONL frame emitted by Claude Code (`stream-json`), Codex (`exec --json`),
/// or Grok CLI (`--output-format streaming-json`) into zero or more normalized `SubagentEvent`s.
pub fn parse_streaming_json_line(line: &str) -> (Vec<SubagentEvent>, Option<String>) {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return (Vec::new(), None);
    }
    let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
        let plain = render_vt100_plain_text(trimmed);
        if plain.is_empty() {
            return (Vec::new(), None);
        }
        return (
            vec![SubagentEvent {
                kind: SubagentEventKind::Log,
                text: plain,
                tool_name: None,
                session_id: None,
            }],
            None,
        );
    };

    let mut events = Vec::new();
    let mut session_id = val
        .get("session_id")
        .or_else(|| val.get("sessionId"))
        .or_else(|| val.get("thread_id"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let ev_type = val.get("type").and_then(Value::as_str).unwrap_or("");
    match ev_type {
        // Grok CLI native `streaming-json` frames
        "text" | "text_delta" => {
            if let Some(t) = val
                .get("text")
                .or_else(|| val.get("delta"))
                .and_then(Value::as_str)
                && !t.is_empty()
            {
                events.push(SubagentEvent {
                    kind: SubagentEventKind::Text,
                    text: t.to_string(),
                    tool_name: None,
                    session_id: session_id.clone(),
                });
            }
        }
        "tool_call" | "tool_use" => {
            let name = val
                .get("name")
                .or_else(|| val.get("tool"))
                .and_then(Value::as_str)
                .unwrap_or("tool")
                .to_string();
            let args = val
                .get("arguments")
                .or_else(|| val.get("input"))
                .map(Value::to_string)
                .unwrap_or_default();
            events.push(SubagentEvent {
                kind: SubagentEventKind::Tool,
                text: format!("{name}: {args}"),
                tool_name: Some(name),
                session_id: session_id.clone(),
            });
        }
        "tool_result" => {
            let text = val
                .get("output")
                .or_else(|| val.get("content"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            events.push(SubagentEvent {
                kind: SubagentEventKind::ToolResult,
                text,
                tool_name: val.get("name").and_then(Value::as_str).map(str::to_string),
                session_id: session_id.clone(),
            });
        }
        // Claude Code `assistant` message wrapper with content blocks
        "assistant" => {
            if let Some(blocks) = val
                .get("message")
                .and_then(|m| m.get("content"))
                .and_then(Value::as_array)
            {
                for b in blocks {
                    match b.get("type").and_then(Value::as_str).unwrap_or("") {
                        "text" => {
                            if let Some(t) = b.get("text").and_then(Value::as_str) {
                                events.push(SubagentEvent {
                                    kind: SubagentEventKind::Text,
                                    text: t.to_string(),
                                    tool_name: None,
                                    session_id: session_id.clone(),
                                });
                            }
                        }
                        "tool_use" => {
                            let name = b
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("tool")
                                .to_string();
                            events.push(SubagentEvent {
                                kind: SubagentEventKind::Tool,
                                text: name.clone(),
                                tool_name: Some(name),
                                session_id: session_id.clone(),
                            });
                        }
                        _ => {}
                    }
                }
            }
        }
        // Codex CLI `item.completed` / `agent_message`
        "item.completed" => {
            if let Some(item) = val.get("item")
                && let Some(t) = item.get("text").and_then(Value::as_str)
            {
                events.push(SubagentEvent {
                    kind: SubagentEventKind::Text,
                    text: t.to_string(),
                    tool_name: None,
                    session_id: session_id.clone(),
                });
            }
        }
        "end" | "result" => {
            if session_id.is_none() {
                session_id = val
                    .get("end")
                    .and_then(|e| e.get("sessionId"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
            }
            if let Some(t) = val.get("result").and_then(Value::as_str)
                && !t.is_empty()
            {
                events.push(SubagentEvent {
                    kind: SubagentEventKind::Text,
                    text: t.to_string(),
                    tool_name: None,
                    session_id: session_id.clone(),
                });
            }
        }
        "error" => {
            let msg = val
                .get("message")
                .or_else(|| val.get("error"))
                .and_then(Value::as_str)
                .unwrap_or("Subagent error")
                .to_string();
            events.push(SubagentEvent {
                kind: SubagentEventKind::Error,
                text: msg,
                tool_name: None,
                session_id: session_id.clone(),
            });
        }
        _ => {}
    }

    (events, session_id)
}

/// Spawn a streaming-json headless CLI process and collect normalized events + text + session_id.
pub async fn run_streaming_json_process(
    program: &str,
    args: &[String],
    cwd: Option<&Path>,
    timeout_secs: u64,
) -> Result<SubagentRunResult, SubagentError> {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    let mut child = cmd
        .spawn()
        .map_err(|e| SubagentError::Process(format!("Failed to spawn `{program}`: {e}")))?;

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| SubagentError::Process("Missing stdout pipe".to_string()))?;
    let mut reader = BufReader::new(stdout).lines();

    let mut all_events = Vec::new();
    let mut full_text = String::new();
    let mut session_id = String::new();

    let deadline = tokio::time::Instant::now() + Duration::from_secs(timeout_secs.max(5));
    while let Ok(Ok(Some(line))) = tokio::time::timeout_at(deadline, reader.next_line()).await {
        let (evs, sid) = parse_streaming_json_line(&line);
        if let Some(s) = sid
            && !s.is_empty()
        {
            session_id = s;
        }
        for ev in evs {
            if ev.kind == SubagentEventKind::Text {
                full_text.push_str(&ev.text);
            }
            all_events.push(ev);
        }
    }

    let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
        .await
        .map_err(|_| SubagentError::Process("Subagent process did not exit cleanly".to_string()))?
        .map_err(|e| SubagentError::Process(e.to_string()))?;

    Ok(SubagentRunResult {
        success: status.success(),
        text: full_text,
        session_id,
        events: all_events,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_claude_codex_and_grok_streaming_json_frames() {
        // Grok text + end sessionId
        let (e1, _) = parse_streaming_json_line(r#"{"type":"text","text":"Hello from Grok"}"#);
        assert_eq!(e1.len(), 1);
        assert_eq!(e1[0].kind, SubagentEventKind::Text);
        assert_eq!(e1[0].text, "Hello from Grok");

        let (_, sid) = parse_streaming_json_line(r#"{"type":"end","sessionId":"grok_sess_42"}"#);
        assert_eq!(sid.as_deref(), Some("grok_sess_42"));

        // Claude Code assistant block with tool_use + text
        let (e2, c_sid) = parse_streaming_json_line(
            r#"{"type":"assistant","session_id":"cc_1","message":{"content":[{"type":"tool_use","name":"Read"},{"type":"text","text":"Done"}]}}"#,
        );
        assert_eq!(c_sid.as_deref(), Some("cc_1"));
        assert_eq!(e2.len(), 2);
        assert_eq!(e2[0].kind, SubagentEventKind::Tool);
        assert_eq!(e2[1].text, "Done");

        // Codex item.completed
        let (e3, _) = parse_streaming_json_line(
            r#"{"type":"item.completed","item":{"type":"agent_message","text":"Codex reply"}}"#,
        );
        assert_eq!(e3[0].text, "Codex reply");
    }
}
