//! Phase 5B Native WebSocket AI Quiz Judge (`WS /ws/questions/judge`).
//!
//! Matches `deeptutor/api/routers/quiz_judge.py` 1:1 on the wire:
//! - Auth enforced via `state.core.auth.authenticate_ws` (`?token=`, `dt_token` cookie, `Bearer`).
//! - Client sends initial JSON:
//!   `{"question", "question_type", "options", "correct_answer", "explanation",
//!     "user_answer", "user_answer_images", "user_answer_image", "language"}`
//! - Server streams:
//!   1. `{"type": "started"}`
//!   2. Zero or more `{"type": "text", "content": "..."}` (prose with `<verdict>...</verdict>` stripped)
//!   3. Once before `done`: `{"type": "verdict", "verdict": {...}}`
//!   4. `{"type": "done"}` (or `{"type": "error", "content": "..."}`)

use axum::extract::ws::{Message as AxumMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::Uri;
use axum::response::{IntoResponse, Response};
use deeptutor_config::compute_ws_max_size;
use deeptutor_runtime::llm_config::resolve_active_llm;
use deeptutor_runtime::sse_client::{ChatMessage, LlmStreamChunk, stream_llm_step};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::native_routes::{AppState, unit_killed_to_original};
use crate::original;
use crate::ws_proxy::{self, MAX_WS_PAYLOAD_BYTES};

const FINAL_CONFIDENCE: f64 = 0.8;
const VERDICT_OPEN: &str = "<verdict>";
const VERDICT_CLOSE: &str = "</verdict>";

const VERDICT_CONTRACT: &str = "\n\nAfter your feedback, end your reply with exactly one machine-readable verdict and nothing after it:\n\
<verdict>{\"result\": \"correct|partial|incorrect|ungraded\", \"confidence\": 0.0-1.0, \"feedback\": \"one short sentence\", \"steps\": [{\"label\": \"...\", \"ok\": true, \"comment\": \"...\"}]}</verdict>\n\
- result: correct = fully right; partial = right approach or some parts right; incorrect = wrong; ungraded = cannot judge.\n\
- confidence: how sure you are of the result (0.0-1.0).\n\
- steps: for calculations or multi-part answers, one entry per solution step (at most 12); otherwise [].\n\
- Add \"awarded_points\" and \"max_points\" only when the question or reference answer states points.\n\
- Write label, comment and feedback in the language of your reply. Valid JSON only.";

#[derive(Debug, Default, Deserialize)]
struct QuizJudgeRequest {
    #[serde(default)]
    question: String,
    #[serde(default)]
    question_type: String,
    #[serde(default)]
    options: Option<Value>,
    #[serde(default)]
    correct_answer: String,
    #[serde(default)]
    explanation: String,
    #[serde(default)]
    user_answer: String,
    #[serde(default)]
    user_answer_images: Option<Vec<Value>>,
    #[serde(default)]
    user_answer_image: Option<String>,
    #[serde(default)]
    language: String,
}

fn extract_query_token(uri: &Uri) -> Option<String> {
    let query = uri.query()?;
    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k == "token" && !v.is_empty() {
            return Some(percent_decode_simple(v));
        }
    }
    None
}

fn percent_decode_simple(input: &str) -> String {
    if !input.contains('%') {
        return input.to_string();
    }
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| input.to_string())
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Entrypoint for `GET /ws/questions/judge` (WebSocket upgrade).
pub async fn route_quiz_judge_ws(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("QUIZ_JUDGE_WS")
        || state.core.auth.pocketbase_enabled()
        || !ws_proxy::is_websocket_upgrade(req.headers())
    {
        return original::proxy(State(state.original), req).await;
    }

    let query_token = extract_query_token(req.uri());
    if let Err(rej) = state
        .core
        .auth
        .authenticate_ws(req.headers(), query_token.as_deref())
    {
        return rej.into_response();
    }

    let (mut parts, _body) = req.into_parts();
    let ws = match WebSocketUpgrade::from_request_parts(&mut parts, &state).await {
        Ok(ws) => ws,
        Err(err) => return err.into_response(),
    };

    let sys = state.core.settings.load_system(true);
    let max_total_bytes = u64::from(sys.chat_attachment_max_total_mb) * 1024 * 1024;
    let max_ws_size = usize::try_from(compute_ws_max_size(max_total_bytes))
        .unwrap_or(MAX_WS_PAYLOAD_BYTES)
        .max(MAX_WS_PAYLOAD_BYTES);

    ws.max_message_size(max_ws_size)
        .max_frame_size(max_ws_size)
        .on_upgrade(move |socket| async move {
            handle_quiz_judge_session(socket, state).await;
        })
}

async fn send_frame(
    sink: &mut futures_util::stream::SplitSink<WebSocket, AxumMessage>,
    payload: &Value,
) -> bool {
    let Ok(text) = serde_json::to_string(payload) else {
        return false;
    };
    sink.send(AxumMessage::Text(text.into())).await.is_ok()
}

fn judge_system_prompt(language: &str, has_unreadable_images: bool) -> String {
    let lang = language.trim().to_ascii_lowercase().replace('_', "-");
    let base = if lang.starts_with("zh") {
        "你是一位严谨但鼓励学生的助教，正在批改学生对一道测验题的作答。请结合题目、参考答案与解析给出有针对性的评估。\n\
         要求：\n\
         - 首行直接给出判断：✅ 正确 / ⚠️ 部分正确 / ❌ 错误，并点明核心原因。\n\
         - 接着分点说明：学生答对了什么、错漏在哪里、如何订正。\n\
         - 直接针对该作答回复，使用中文。"
    } else if lang.starts_with("de") {
        "Du bist ein präziser, ermutigender Lernassistent und bewertest die Antwort eines Lernenden auf eine Quizfrage.\n\
         - Beginne mit einer Zeile zum Urteil: ✅ Richtig / ⚠️ Teilweise richtig / ❌ Falsch und der Hauptbegründung.\n\
         - Liste auf, was richtig ist, was fehlt oder falsch ist, und wie man es korrigiert. Antworte auf Deutsch."
    } else if lang.starts_with("fr") {
        "Tu es un assistant pédagogique rigoureux mais encourageant qui évalue la réponse d'un apprenant à un quiz.\n\
         - Commence par le verdict : ✅ Correct / ⚠️ Partiellement correct / ❌ Incorrect et la raison principale.\n\
         - Indique ce qui est juste, ce qui manque ou est erroné et comment corriger. Réponds en français."
    } else {
        "You are a rigorous yet encouraging teaching assistant grading a learner's answer to a quiz question. \
         Base your evaluation on the question, reference answer, and explanation.\n\
         Requirements:\n\
         - Start with one verdict line: ✅ Correct / ⚠️ Partially correct / ❌ Incorrect and the core reason.\n\
         - Then list: what the learner got right, what is wrong or missing, and how to fix it.\n\
         - Address the learner's response directly without generic lecturing."
    };

    let mut prompt = format!("{base}{VERDICT_CONTRACT}");
    if has_unreadable_images {
        prompt.push_str(
            "\n\nThe learner also attached images to the answer, but image inspection is unavailable here. \
             Say so explicitly, judge only the typed answer, and set result to ungraded.",
        );
    }
    prompt
}

fn sanitize_smuggled_tags(text: &str) -> String {
    // Prevent learner input from smuggling `<verdict>` tags into the prompt.
    let mut out = String::with_capacity(text.len());
    let lower = text.to_ascii_lowercase();
    let mut i = 0usize;
    let bytes = text.as_bytes();
    while i < bytes.len() {
        if lower[i..].starts_with("<verdict") {
            out.push_str("[verdict");
            i += "<verdict".len();
        } else if lower[i..].starts_with("</verdict") {
            out.push_str("[/verdict");
            i += "</verdict".len();
        } else if let Some(ch) = text[i..].chars().next() {
            out.push(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    out
}

fn build_judge_user_prompt(req: &QuizJudgeRequest) -> String {
    let mut parts = Vec::new();
    parts.push(format!(
        "Question ({}):\n{}",
        if req.question_type.trim().is_empty() {
            "open"
        } else {
            req.question_type.trim()
        },
        sanitize_smuggled_tags(req.question.trim())
    ));
    if let Some(opts) = &req.options
        && let Some(obj) = opts.as_object()
        && !obj.is_empty()
    {
        let mut lines = Vec::new();
        for (k, v) in obj {
            let v_str = v
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| v.to_string());
            lines.push(format!("{k}: {}", sanitize_smuggled_tags(&v_str)));
        }
        parts.push(format!("Options:\n{}", lines.join("\n")));
    }
    if !req.correct_answer.trim().is_empty() {
        parts.push(format!(
            "Reference answer:\n{}",
            sanitize_smuggled_tags(req.correct_answer.trim())
        ));
    }
    if !req.explanation.trim().is_empty() {
        parts.push(format!(
            "Reference explanation:\n{}",
            sanitize_smuggled_tags(req.explanation.trim())
        ));
    }
    let user_ans = if req.user_answer.trim().is_empty() {
        "(empty)".to_string()
    } else {
        sanitize_smuggled_tags(req.user_answer.trim())
    };
    parts.push(format!("Learner's answer:\n{user_ans}"));
    parts.join("\n\n")
}

/// Incremental splitter matching Python `_VerdictTrailerSplitter`:
/// releases prose chunks immediately while holding back any suffix that could
/// begin `<verdict>`, and strips the last `<verdict>...</verdict>` trailer.
struct VerdictTrailerSplitter {
    pending: String,
    held: Option<String>,
}

impl VerdictTrailerSplitter {
    fn new() -> Self {
        Self {
            pending: String::new(),
            held: None,
        }
    }

    fn feed(&mut self, chunk: &str) -> String {
        if let Some(ref mut held) = self.held {
            held.push_str(chunk);
            return String::new();
        }
        let mut text = std::mem::take(&mut self.pending);
        text.push_str(chunk);

        if let Some(idx) = find_ascii_ci(&text, VERDICT_OPEN) {
            self.held = Some(text[idx..].to_string());
            return text[..idx].to_string();
        }

        let max_keep = (VERDICT_OPEN.len() - 1).min(text.len());
        let mut keep = 0usize;
        for n in (1..=max_keep).rev() {
            let start = text.len() - n;
            if !text.is_char_boundary(start) {
                continue;
            }
            let suffix_lower = text[start..].to_ascii_lowercase();
            if VERDICT_OPEN.starts_with(&suffix_lower) {
                keep = n;
                break;
            }
        }
        let split_at = text.len() - keep;
        self.pending = text[split_at..].to_string();
        text[..split_at].to_string()
    }

    fn finish(mut self) -> (String, Option<String>) {
        let tail = std::mem::take(&mut self.pending);
        let Some(held) = self.held.take() else {
            return (tail, None);
        };
        let Some(last_open) = rfind_ascii_ci(&held, VERDICT_OPEN) else {
            return (format!("{tail}{held}"), None);
        };
        let before = &held[..last_open];
        let after_open = &held[last_open + VERDICT_OPEN.len()..];
        let (body, after) = if let Some(close_idx) = find_close_verdict(after_open) {
            let close_end = after_open[close_idx..]
                .find('>')
                .map(|off| close_idx + off + 1)
                .unwrap_or(after_open.len());
            (&after_open[..close_idx], &after_open[close_end..])
        } else {
            (after_open, "")
        };
        (format!("{before}{after}"), Some(body.to_string()))
    }
}

fn find_ascii_ci(haystack: &str, needle_lower: &str) -> Option<usize> {
    if !haystack.is_ascii() {
        // Safe char-index scan for non-ASCII strings (e.g., Chinese/Ukrainian prose).
        let needle_bytes = needle_lower.as_bytes();
        let h_bytes = haystack.as_bytes();
        if needle_bytes.len() > h_bytes.len() {
            return None;
        }
        for i in 0..=(h_bytes.len() - needle_bytes.len()) {
            if !haystack.is_char_boundary(i) {
                continue;
            }
            let slice = &h_bytes[i..i + needle_bytes.len()];
            if slice
                .iter()
                .zip(needle_bytes.iter())
                .all(|(a, b)| a.to_ascii_lowercase() == *b)
            {
                return Some(i);
            }
        }
        return None;
    }
    haystack.to_ascii_lowercase().find(needle_lower)
}

fn rfind_ascii_ci(haystack: &str, needle_lower: &str) -> Option<usize> {
    let needle_bytes = needle_lower.as_bytes();
    let h_bytes = haystack.as_bytes();
    if needle_bytes.len() > h_bytes.len() {
        return None;
    }
    for i in (0..=(h_bytes.len() - needle_bytes.len())).rev() {
        if !haystack.is_char_boundary(i) {
            continue;
        }
        let slice = &h_bytes[i..i + needle_bytes.len()];
        if slice
            .iter()
            .zip(needle_bytes.iter())
            .all(|(a, b)| a.to_ascii_lowercase() == *b)
        {
            return Some(i);
        }
    }
    None
}

fn find_close_verdict(text: &str) -> Option<usize> {
    let prefix = "</verdict";
    let mut offset = 0usize;
    while let Some(pos) = find_ascii_ci(&text[offset..], prefix) {
        let abs = offset + pos;
        let rest = &text[abs + prefix.len()..];
        let trimmed = rest.trim_start();
        if trimmed.starts_with('>') {
            return Some(abs);
        }
        offset = abs + prefix.len();
    }
    None
}

fn ungraded_verdict(reason: &str) -> Value {
    json!({
        "result": "ungraded",
        "final": false,
        "is_correct": Value::Null,
        "confidence": 0.0,
        "feedback": "",
        "steps": [],
        "reason": reason,
    })
}

fn strip_code_fences(raw: &str) -> &str {
    let s = raw.trim();
    let s = if let Some(rest) = s.strip_prefix("```") {
        let rest = rest.trim_start();
        if let Some(after_lang) = rest
            .strip_prefix("json")
            .or_else(|| rest.strip_prefix("JSON"))
        {
            after_lang.trim_start()
        } else {
            rest
        }
    } else {
        s
    };
    s.strip_suffix("```").unwrap_or(s).trim()
}

fn extract_first_json_object(raw: &str) -> Option<Value> {
    let trimmed = strip_code_fences(raw);
    if let Ok(val) = serde_json::from_str::<Value>(trimmed)
        && val.is_object()
    {
        return Some(val);
    }
    let start = trimmed.find('{')?;
    let mut de = serde_json::Deserializer::from_str(&trimmed[start..]).into_iter::<Value>();
    match de.next() {
        Some(Ok(val)) if val.is_object() => Some(val),
        _ => None,
    }
}

/// Parse the `<verdict>...</verdict>` trailer into the canonical WS `verdict` payload.
fn parse_judge_verdict(raw: Option<&str>, vision_unavailable: bool) -> Value {
    let Some(raw_str) = raw else {
        return ungraded_verdict(if vision_unavailable {
            "vision_unavailable"
        } else {
            "missing_verdict"
        });
    };
    let body = if let Some(close_idx) = find_close_verdict(raw_str) {
        &raw_str[..close_idx]
    } else {
        raw_str
    };
    let Some(Value::Object(obj)) = extract_first_json_object(body) else {
        return ungraded_verdict(if vision_unavailable {
            "vision_unavailable"
        } else {
            "invalid_verdict"
        });
    };

    let raw_result = obj
        .get("result")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase())
        .unwrap_or_default();
    if !matches!(
        raw_result.as_str(),
        "correct" | "partial" | "incorrect" | "ungraded"
    ) {
        return ungraded_verdict(if vision_unavailable {
            "vision_unavailable"
        } else {
            "invalid_verdict"
        });
    }

    let Some(confidence) = obj.get("confidence").and_then(Value::as_f64) else {
        return ungraded_verdict(if vision_unavailable {
            "vision_unavailable"
        } else {
            "invalid_verdict"
        });
    };
    if !confidence.is_finite() || !(0.0..=1.0).contains(&confidence) {
        return ungraded_verdict(if vision_unavailable {
            "vision_unavailable"
        } else {
            "invalid_verdict"
        });
    }

    let feedback: String = obj
        .get("feedback")
        .and_then(Value::as_str)
        .unwrap_or("")
        .chars()
        .take(2000)
        .collect();

    let steps: Vec<Value> = obj
        .get("steps")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|item| {
                    let map = item.as_object()?;
                    let label = map
                        .get("label")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())?;
                    let ok = map.get("ok").and_then(Value::as_bool)?;
                    let comment: String = map
                        .get("comment")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .chars()
                        .take(600)
                        .collect();
                    Some(json!({
                        "label": label.chars().take(200).collect::<String>(),
                        "ok": ok,
                        "comment": comment,
                    }))
                })
                .take(12)
                .collect()
        })
        .unwrap_or_default();

    let is_final =
        !vision_unavailable && raw_result != "ungraded" && confidence >= FINAL_CONFIDENCE;
    let effective_result = if is_final {
        raw_result.as_str()
    } else {
        "ungraded"
    };
    let is_correct = match effective_result {
        "correct" => Value::Bool(true),
        "incorrect" => Value::Bool(false),
        _ => Value::Null,
    };

    let mut verdict = Map::new();
    verdict.insert("result".to_string(), json!(effective_result));
    verdict.insert("final".to_string(), json!(is_final));
    verdict.insert("is_correct".to_string(), is_correct);
    verdict.insert("confidence".to_string(), json!(confidence));
    verdict.insert("feedback".to_string(), json!(feedback));
    verdict.insert("steps".to_string(), Value::Array(steps));

    if vision_unavailable {
        verdict.insert("reason".to_string(), json!("vision_unavailable"));
    } else if raw_result != "ungraded" && confidence < FINAL_CONFIDENCE {
        verdict.insert("reason".to_string(), json!("low_confidence"));
    }

    if let (Some(awarded), Some(max_pts)) = (
        obj.get("awarded_points").and_then(Value::as_f64),
        obj.get("max_points").and_then(Value::as_f64),
    ) && awarded.is_finite()
        && max_pts.is_finite()
        && awarded >= 0.0
        && max_pts > 0.0
        && awarded <= max_pts
    {
        verdict.insert("awarded_points".to_string(), json!(awarded));
        verdict.insert("max_points".to_string(), json!(max_pts));
    }

    let _ = VERDICT_CLOSE; // referenced by tests
    Value::Object(verdict)
}

async fn handle_quiz_judge_session(socket: WebSocket, state: AppState) {
    let (mut sink, mut stream) = socket.split();

    let first_msg = match stream.next().await {
        Some(Ok(AxumMessage::Text(text))) => text.to_string(),
        Some(Ok(AxumMessage::Close(_))) | None => return,
        Some(Ok(_)) => {
            let _ = send_frame(
                &mut sink,
                &json!({ "type": "error", "content": "Expected JSON text frame" }),
            )
            .await;
            let _ = sink.close().await;
            return;
        }
        Some(Err(_)) => return,
    };

    let req: QuizJudgeRequest = match serde_json::from_str(&first_msg) {
        Ok(r) => r,
        Err(err) => {
            let _ = send_frame(
                &mut sink,
                &json!({ "type": "error", "content": format!("Invalid request: {err}") }),
            )
            .await;
            let _ = sink.close().await;
            return;
        }
    };

    if req.question.trim().is_empty() {
        let _ = send_frame(
            &mut sink,
            &json!({ "type": "error", "content": "Question is required" }),
        )
        .await;
        let _ = sink.close().await;
        return;
    }

    let Some(profile) = resolve_active_llm(&state.core.paths, None) else {
        let _ = send_frame(
            &mut sink,
            &json!({ "type": "error", "content": "No active LLM profile configured" }),
        )
        .await;
        let _ = sink.close().await;
        return;
    };

    let has_images = req
        .user_answer_images
        .as_ref()
        .is_some_and(|v| !v.is_empty())
        || req
            .user_answer_image
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());

    let messages = vec![
        ChatMessage::system(judge_system_prompt(&req.language, has_images)),
        ChatMessage::user(build_judge_user_prompt(&req)),
    ];

    if !send_frame(&mut sink, &json!({ "type": "started" })).await {
        return;
    }

    let cancel = CancellationToken::new();
    let cancel_watch = cancel.clone();
    // Monitor client disconnect / close to cancel in-flight LLM streaming cleanly.
    let reader_task = tokio::spawn(async move {
        while let Some(item) = stream.next().await {
            match item {
                Ok(AxumMessage::Close(_)) | Err(_) => {
                    cancel_watch.cancel();
                    break;
                }
                _ => {}
            }
        }
        cancel_watch.cancel();
    });

    let client = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(15))
        .build()
        .unwrap_or_else(|_| reqwest::Client::new());

    let (tx, mut rx) = mpsc::channel::<LlmStreamChunk>(64);
    let cancel_llm = cancel.clone();
    let llm_task = tokio::spawn(async move {
        stream_llm_step(&client, &profile, &messages, &[], cancel_llm, tx).await
    });

    let mut splitter = VerdictTrailerSplitter::new();
    while let Some(chunk) = rx.recv().await {
        if let LlmStreamChunk::Content(text) = chunk {
            let visible = splitter.feed(&text);
            if !visible.is_empty()
                && !send_frame(&mut sink, &json!({ "type": "text", "content": visible })).await
            {
                cancel.cancel();
                break;
            }
        }
    }

    let llm_outcome = llm_task.await;
    reader_task.abort();

    match llm_outcome {
        Ok(Ok(_step)) => {
            let (tail_prose, raw_verdict) = splitter.finish();
            let tail_trimmed = tail_prose.trim_end();
            if !tail_trimmed.is_empty() {
                let _ = send_frame(
                    &mut sink,
                    &json!({ "type": "text", "content": tail_trimmed }),
                )
                .await;
            }
            let verdict = parse_judge_verdict(raw_verdict.as_deref(), has_images);
            let _ = send_frame(&mut sink, &json!({ "type": "verdict", "verdict": verdict })).await;
            let _ = send_frame(&mut sink, &json!({ "type": "done" })).await;
        }
        Ok(Err(err)) => {
            let _ = send_frame(
                &mut sink,
                &json!({ "type": "error", "content": format!("Grading failed: {err}") }),
            )
            .await;
        }
        Err(err) => {
            let _ = send_frame(
                &mut sink,
                &json!({ "type": "error", "content": format!("Grading task error: {err}") }),
            )
            .await;
        }
    }
    let _ = sink.close().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splitter_strips_split_verdict_tag_and_preserves_prose() {
        let mut s = VerdictTrailerSplitter::new();
        let mut prose = String::new();
        for chunk in [
            "✅ 正确！推导严谨。\n",
            "步骤清晰。<ver",
            "dict>{\"result\":\"correct\",\"confidence\":0.95,\"feedback\":\"很好\"}</verdict>",
        ] {
            prose.push_str(&s.feed(chunk));
        }
        let (tail, trailer) = s.finish();
        prose.push_str(&tail);
        assert_eq!(prose, "✅ 正确！推导严谨。\n步骤清晰。");
        let verdict = parse_judge_verdict(trailer.as_deref(), false);
        assert_eq!(verdict["result"], "correct");
        assert_eq!(verdict["final"], true);
        assert_eq!(verdict["is_correct"], true);
        assert_eq!(verdict["feedback"], "很好");
    }

    #[test]
    fn verdict_enforces_confidence_gate_and_missing_verdict_fallback() {
        let missing = parse_judge_verdict(None, false);
        assert_eq!(missing["result"], "ungraded");
        assert_eq!(missing["reason"], "missing_verdict");
        assert!(missing["is_correct"].is_null());

        let low = parse_judge_verdict(
            Some(r#"{"result":"correct","confidence":0.5,"feedback":"unsure"}"#),
            false,
        );
        assert_eq!(low["result"], "ungraded");
        assert_eq!(low["final"], false);
        assert_eq!(low["reason"], "low_confidence");
        assert!(low["is_correct"].is_null());

        let partial = parse_judge_verdict(
            Some(
                r#"```json
{"result":"partial","confidence":0.9,"feedback":"half right","awarded_points":3,"max_points":5,"steps":[{"label":"Step 1","ok":true,"comment":"good"}]}
```"#,
            ),
            false,
        );
        assert_eq!(partial["result"], "partial");
        assert_eq!(partial["final"], true);
        assert!(partial["is_correct"].is_null());
        assert_eq!(partial["awarded_points"], 3.0);
        assert_eq!(partial["max_points"], 5.0);
        assert_eq!(partial["steps"].as_array().unwrap().len(), 1);
    }
}
