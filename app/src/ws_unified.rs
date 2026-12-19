//! Phase 2 Hybrid Native Unified WebSocket (`/ws`) handler implementing
//! DeepTutor Turn Protocol v2.0 (`web/contracts/schema/turn-protocol.json`).
//!
//! Architecture:
//! - Pure-chat turns backed by an OpenAI-compatible LLM execute **natively in Rust**
//!   via `deeptutor_runtime::TurnCoordinator`, persisting directly to the shared
//!   SQLite WAL store (`chat_history.db`) with full `subscribe_turn` / `resume_from`
//!   / `cancel_turn` / `check_active_turn` support.
//! - Non-admitted turns (non-`chat` capabilities like `deep_research`, KB/RAG,
//!   attachments, tools/MCP, workspace-scoped surfaces, or non-OpenAI providers)
//!   transparently establish a **lazy per-socket upstream WS relay** to the Python
//!   backend and multiplex upstream frames back onto the same browser WebSocket.
//! - Setting `RUST_ANYTHING_UNIT_UNIFIED_WS=original` bypasses this handler entirely
//!   and routes `/ws` through `ws_proxy.rs` straight to Python.

use std::collections::HashMap;

use axum::extract::ws::{Message as AxumMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::{HeaderMap, Uri};
use axum::response::{IntoResponse, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::compute_ws_max_size;
use deeptutor_runtime::RegenerateOutcome;
use deeptutor_runtime::llm_config::{
    AdmissionDecision, check_native_admission_for_user, resolve_active_llm,
};
use deeptutor_runtime::protocol::{
    ClientCommand, CommandAckEvent, PongEvent, ProtocolErrorEvent, parse_client_command,
};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async_with_config;
use tokio_tungstenite::tungstenite::Message as TungMessage;

use crate::native_routes::{AppState, unit_killed_to_original};
use crate::original::{self, Original};
use crate::ws_proxy::{self, MAX_WS_PAYLOAD_BYTES, build_upstream_ws_request, default_ws_config};

struct UpstreamRelay {
    tx: mpsc::Sender<String>,
    tasks: Vec<JoinHandle<()>>,
}

impl UpstreamRelay {
    fn abort_all(self) {
        for handle in self.tasks {
            handle.abort();
        }
    }
}

fn has_workspace_scope(headers: &HeaderMap, uri: &Uri) -> bool {
    let has_ws_header = headers
        .get("x-deeptutor-workspace")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| !v.trim().is_empty());
    let has_ws_query = uri.query().is_some_and(|q| {
        q.split('&').any(|pair| {
            pair.strip_prefix("dt_workspace=")
                .is_some_and(|v| !v.trim().is_empty())
        })
    });
    has_ws_header || has_ws_query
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

pub async fn route_unified_ws(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("UNIFIED_WS")
        || state.core.auth.pocketbase_enabled()
        || (!state.original.is_standalone() && has_workspace_scope(req.headers(), req.uri()))
        || !ws_proxy::is_websocket_upgrade(req.headers())
    {
        return original::proxy(State(state.original), req).await;
    }

    let query_token = extract_query_token(req.uri());
    let user = match state
        .core
        .auth
        .authenticate_ws(req.headers(), query_token.as_deref())
    {
        Ok(u) => u,
        Err(rej) => return rej.into_response(),
    };

    let target = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str().to_owned())
        .unwrap_or_else(|| "/ws".to_owned());
    let client_headers = req.headers().clone();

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
            handle_unified_ws_session(socket, state, user, target, client_headers).await;
        })
}

fn standalone_rejection_message(reason: &str) -> String {
    match reason {
        "no_active_llm_profile" | "incomplete_llm_profile" => {
            "No active LLM model is configured. Please configure a language model in Settings."
                .to_string()
        }
        "unsupported_llm_wire_protocol" => {
            "The configured LLM API format is not supported by the native Rust runtime.".to_string()
        }
        "knowledge_base_rag_attached" => {
            "One or more attached knowledge bases are not indexed for native retrieval yet."
                .to_string()
        }
        "attachments_require_extractor" => {
            "One or more attachments require an unsupported document extractor.".to_string()
        }
        "references_require_python_context" => {
            "Selected notebook/history/question references are not supported in standalone Rust chat yet."
                .to_string()
        }
        "unported_tool_requested" => {
            "One or more requested tools are not available in standalone Rust mode.".to_string()
        }
        "manim_requires_external_boundary_b01" => {
            "Manim rendering requires configuring an external Manim runtime.".to_string()
        }
        "audio_overview_missing_kb" => {
            "Audio Overview requires at least one attached knowledge base.".to_string()
        }
        other => format!("Request is not supported in standalone Rust mode ({other})."),
    }
}

async fn send_json<T: Serialize>(out_tx: &mpsc::Sender<AxumMessage>, payload: &T) {
    if let Ok(text) = serde_json::to_string(payload) {
        let _ = out_tx.send(AxumMessage::Text(text.into())).await;
    }
}

async fn ensure_and_forward_upstream(
    upstream: &mut Option<UpstreamRelay>,
    original: &Original,
    target: &str,
    client_headers: &HeaderMap,
    out_tx: &mpsc::Sender<AxumMessage>,
    raw_text: &str,
) -> Result<(), String> {
    let needs_connect = upstream.as_ref().is_none_or(|relay| relay.tx.is_closed());

    if needs_connect {
        if let Some(old) = upstream.take() {
            old.abort_all();
        }
        let req = build_upstream_ws_request(original.upstream_base(), target, client_headers)?;
        let (ws_stream, _resp) = connect_async_with_config(req, Some(default_ws_config()), true)
            .await
            .map_err(|err| format!("upstream websocket connect failed: {err}"))?;

        let (mut up_sink, mut up_stream) = ws_stream.split();
        let (up_tx, mut up_rx) = mpsc::channel::<String>(256);

        let writer = tokio::spawn(async move {
            while let Some(msg) = up_rx.recv().await {
                if up_sink.send(TungMessage::Text(msg.into())).await.is_err() {
                    break;
                }
            }
            let _ = up_sink.close().await;
        });

        let client_out = out_tx.clone();
        let reader = tokio::spawn(async move {
            while let Some(item) = up_stream.next().await {
                let Ok(msg) = item else {
                    break;
                };
                match msg {
                    TungMessage::Text(text) => {
                        if client_out
                            .send(AxumMessage::Text(text.as_str().to_owned().into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    TungMessage::Binary(bin) => {
                        if client_out.send(AxumMessage::Binary(bin)).await.is_err() {
                            break;
                        }
                    }
                    TungMessage::Close(_) => break,
                    _ => {}
                }
            }
        });

        *upstream = Some(UpstreamRelay {
            tx: up_tx,
            tasks: vec![writer, reader],
        });
    }

    if let Some(relay) = upstream.as_ref() {
        relay
            .tx
            .send(raw_text.to_owned())
            .await
            .map_err(|_| "upstream relay closed".to_string())
    } else {
        Err("upstream relay unavailable".to_string())
    }
}

async fn start_native_subscription(
    subscriptions: &mut HashMap<String, JoinHandle<()>>,
    key: String,
    state: &AppState,
    user: &CurrentUser,
    turn_id: String,
    after_seq: i64,
    out_tx: &mpsc::Sender<AxumMessage>,
) {
    if let Some(prev) = subscriptions.remove(&key) {
        prev.abort();
    }
    let mut rx = state
        .coordinator
        .subscribe_turn(
            state.core.paths.clone(),
            user.id.clone(),
            user.is_admin(),
            turn_id,
            after_seq,
        )
        .await;
    let tx = out_tx.clone();
    let handle = tokio::spawn(async move {
        while let Some(ev) = rx.recv().await {
            if let Ok(json) = serde_json::to_string(&ev)
                && tx.send(AxumMessage::Text(json.into())).await.is_err()
            {
                break;
            }
        }
    });
    subscriptions.insert(key, handle);
}

async fn handle_unified_ws_session(
    socket: WebSocket,
    state: AppState,
    user: CurrentUser,
    target: String,
    client_headers: HeaderMap,
) {
    let (mut client_tx, mut client_rx) = socket.split();
    let (out_tx, mut out_rx) = mpsc::channel::<AxumMessage>(512);

    let writer_task = tokio::spawn(async move {
        while let Some(msg) = out_rx.recv().await {
            let is_close = matches!(msg, AxumMessage::Close(_));
            if client_tx.send(msg).await.is_err() || is_close {
                break;
            }
        }
        let _ = client_tx.close().await;
    });

    let mut subscriptions: HashMap<String, JoinHandle<()>> = HashMap::new();
    let mut upstream: Option<UpstreamRelay> = None;

    while let Some(item) = client_rx.next().await {
        let Ok(msg) = item else {
            break;
        };
        match msg {
            AxumMessage::Text(raw_utf8) => {
                let raw = raw_utf8.as_str();
                let (cmd, _decoded) = match parse_client_command(raw) {
                    Ok(parsed) => parsed,
                    Err(proto_err) => {
                        send_json(&out_tx, &proto_err).await;
                        continue;
                    }
                };

                match cmd {
                    ClientCommand::Ping => {
                        send_json(&out_tx, &PongEvent::new()).await;
                    }
                    ClientCommand::CheckActiveTurn { session_id } => {
                        let sid = session_id.trim();
                        if sid.is_empty() {
                            send_json(
                                &out_tx,
                                &ProtocolErrorEvent::new(
                                    "missing_session_id",
                                    "Missing session_id.",
                                    false,
                                    "",
                                    "",
                                ),
                            )
                            .await;
                            continue;
                        }
                        let info = state
                            .coordinator
                            .check_active_turn(&state.core.paths, &user.id, user.is_admin(), sid)
                            .await;
                        send_json(&out_tx, &info).await;
                    }
                    ClientCommand::StartTurn(payload) => {
                        let profile =
                            resolve_active_llm(&state.core.paths, payload.llm_selection.as_ref());
                        match check_native_admission_for_user(
                            &payload,
                            profile.as_ref(),
                            &state.core.paths,
                            &user.id,
                            user.is_admin(),
                        ) {
                            AdmissionDecision::NativeRust => {
                                let Some(llm) = profile else {
                                    continue;
                                };
                                let sid_hint = payload.session_id.clone().unwrap_or_default();
                                match state
                                    .coordinator
                                    .start_native_chat_turn(
                                        state.core.paths.clone(),
                                        user.id.clone(),
                                        user.is_admin(),
                                        *payload,
                                        llm,
                                    )
                                    .await
                                {
                                    Ok((_sid, turn_id)) => {
                                        start_native_subscription(
                                            &mut subscriptions,
                                            turn_id.clone(),
                                            &state,
                                            &user,
                                            turn_id,
                                            0,
                                            &out_tx,
                                        )
                                        .await;
                                    }
                                    Err(err) => {
                                        send_json(
                                            &out_tx,
                                            &ProtocolErrorEvent::new(
                                                "start_turn_rejected",
                                                err,
                                                true,
                                                sid_hint,
                                                "",
                                            ),
                                        )
                                        .await;
                                    }
                                }
                            }
                            AdmissionDecision::FallbackPython(reason) => {
                                if state.original.is_standalone() {
                                    tracing::warn!(
                                        reason,
                                        "Rejecting start_turn in standalone Rust mode"
                                    );
                                    send_json(
                                        &out_tx,
                                        &ProtocolErrorEvent::new(
                                            "start_turn_rejected",
                                            standalone_rejection_message(reason),
                                            false,
                                            payload.session_id.unwrap_or_default(),
                                            "",
                                        ),
                                    )
                                    .await;
                                    continue;
                                }
                                tracing::debug!(
                                    reason,
                                    "Relaying start_turn command to Python upstream /ws"
                                );
                                if let Err(err) = ensure_and_forward_upstream(
                                    &mut upstream,
                                    &state.original,
                                    &target,
                                    &client_headers,
                                    &out_tx,
                                    raw,
                                )
                                .await
                                {
                                    send_json(
                                        &out_tx,
                                        &ProtocolErrorEvent::new(
                                            "start_turn_rejected",
                                            err,
                                            true,
                                            payload.session_id.unwrap_or_default(),
                                            "",
                                        ),
                                    )
                                    .await;
                                }
                            }
                        }
                    }
                    ClientCommand::SubscribeTurn { turn_id, after_seq }
                    | ClientCommand::ResumeFrom {
                        turn_id,
                        seq: after_seq,
                    } => {
                        let tid = turn_id.trim().to_string();
                        if tid.is_empty() {
                            send_json(
                                &out_tx,
                                &ProtocolErrorEvent::new(
                                    "missing_turn_id",
                                    "Missing turn_id.",
                                    false,
                                    "",
                                    "",
                                ),
                            )
                            .await;
                            continue;
                        }
                        if state
                            .coordinator
                            .is_turn_active_in_other_worker(
                                &state.core.paths,
                                &user.id,
                                user.is_admin(),
                                &tid,
                            )
                            .await
                        {
                            if let Err(err) = ensure_and_forward_upstream(
                                &mut upstream,
                                &state.original,
                                &target,
                                &client_headers,
                                &out_tx,
                                raw,
                            )
                            .await
                            {
                                send_json(
                                    &out_tx,
                                    &ProtocolErrorEvent::new(
                                        "subscription_failed",
                                        err,
                                        true,
                                        "",
                                        tid,
                                    ),
                                )
                                .await;
                            }
                        } else {
                            start_native_subscription(
                                &mut subscriptions,
                                tid.clone(),
                                &state,
                                &user,
                                tid,
                                after_seq,
                                &out_tx,
                            )
                            .await;
                        }
                    }
                    ClientCommand::SubscribeSession {
                        session_id,
                        after_seq,
                    } => {
                        let sid = session_id.trim().to_string();
                        if sid.is_empty() {
                            send_json(
                                &out_tx,
                                &ProtocolErrorEvent::new(
                                    "missing_session_id",
                                    "Missing session_id.",
                                    false,
                                    "",
                                    "",
                                ),
                            )
                            .await;
                            continue;
                        }
                        if let Some(tid) =
                            state.coordinator.active_native_turn_for_session(&sid).await
                        {
                            start_native_subscription(
                                &mut subscriptions,
                                format!("session:{sid}"),
                                &state,
                                &user,
                                tid,
                                after_seq,
                                &out_tx,
                            )
                            .await;
                        } else if state.original.is_standalone() {
                            send_json(
                                &out_tx,
                                &ProtocolErrorEvent::new(
                                    "subscription_failed",
                                    format!("No active turn for session: {sid}"),
                                    false,
                                    sid,
                                    "",
                                ),
                            )
                            .await;
                        } else if let Err(err) = ensure_and_forward_upstream(
                            &mut upstream,
                            &state.original,
                            &target,
                            &client_headers,
                            &out_tx,
                            raw,
                        )
                        .await
                        {
                            send_json(
                                &out_tx,
                                &ProtocolErrorEvent::new("subscription_failed", err, true, sid, ""),
                            )
                            .await;
                        }
                    }
                    ClientCommand::Unsubscribe {
                        turn_id,
                        session_id,
                    } => {
                        if let Some(tid) =
                            turn_id.as_deref().map(str::trim).filter(|s| !s.is_empty())
                            && let Some(h) = subscriptions.remove(tid)
                        {
                            h.abort();
                        }
                        if let Some(sid) = session_id
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            && let Some(h) = subscriptions.remove(&format!("session:{sid}"))
                        {
                            h.abort();
                        }
                        if let Some(relay) = upstream.as_ref()
                            && !relay.tx.is_closed()
                        {
                            let _ = relay.tx.send(raw.to_owned()).await;
                        }
                    }
                    ClientCommand::CancelTurn {
                        turn_id,
                        command_id,
                    } => {
                        let tid = turn_id.trim().to_string();
                        if tid.is_empty() {
                            send_json(
                                &out_tx,
                                &ProtocolErrorEvent::new(
                                    "missing_turn_id",
                                    "Missing turn_id.",
                                    false,
                                    "",
                                    "",
                                ),
                            )
                            .await;
                            continue;
                        }
                        if state.coordinator.is_active_native_turn(&tid).await {
                            let accepted = state.coordinator.cancel_turn_and_wait(&tid).await;
                            let ack = if accepted {
                                CommandAckEvent::ok(command_id, "cancel_turn", tid)
                            } else {
                                CommandAckEvent::rejected(
                                    command_id,
                                    "cancel_turn",
                                    tid.clone(),
                                    "turn_not_active",
                                    format!("Turn is not active or recoverable: {tid}"),
                                )
                            };
                            send_json(&out_tx, &ack).await;
                        } else if upstream.is_some()
                            || state
                                .coordinator
                                .is_turn_active_in_other_worker(
                                    &state.core.paths,
                                    &user.id,
                                    user.is_admin(),
                                    &tid,
                                )
                                .await
                        {
                            if let Err(err) = ensure_and_forward_upstream(
                                &mut upstream,
                                &state.original,
                                &target,
                                &client_headers,
                                &out_tx,
                                raw,
                            )
                            .await
                            {
                                send_json(
                                    &out_tx,
                                    &CommandAckEvent::rejected(
                                        command_id,
                                        "cancel_turn",
                                        tid,
                                        "upstream_unavailable",
                                        err,
                                    ),
                                )
                                .await;
                            }
                        } else {
                            send_json(
                                &out_tx,
                                &CommandAckEvent::rejected(
                                    command_id,
                                    "cancel_turn",
                                    tid.clone(),
                                    "turn_not_active",
                                    format!("Turn is not active or recoverable: {tid}"),
                                ),
                            )
                            .await;
                        }
                    }
                    ClientCommand::UserInput {
                        turn_id,
                        content,
                        command_id,
                        ..
                    } => {
                        let tid = turn_id.trim().to_string();
                        if tid.is_empty() {
                            send_json(
                                &out_tx,
                                &ProtocolErrorEvent::new(
                                    "missing_turn_id",
                                    "Missing turn_id for user_input.",
                                    false,
                                    "",
                                    "",
                                ),
                            )
                            .await;
                            continue;
                        }
                        if state.coordinator.is_active_native_turn(&tid).await {
                            let accepted = state.coordinator.submit_user_input(&tid, content).await;
                            let ack = if accepted {
                                CommandAckEvent::ok(command_id, "user_input", tid)
                            } else {
                                CommandAckEvent::rejected(
                                    command_id,
                                    "user_input",
                                    tid.clone(),
                                    "turn_not_active",
                                    format!("Turn is not active: {tid}"),
                                )
                            };
                            send_json(&out_tx, &ack).await;
                        } else if upstream.is_some()
                            || state
                                .coordinator
                                .is_turn_active_in_other_worker(
                                    &state.core.paths,
                                    &user.id,
                                    user.is_admin(),
                                    &tid,
                                )
                                .await
                        {
                            if let Err(err) = ensure_and_forward_upstream(
                                &mut upstream,
                                &state.original,
                                &target,
                                &client_headers,
                                &out_tx,
                                raw,
                            )
                            .await
                            {
                                send_json(
                                    &out_tx,
                                    &CommandAckEvent::rejected(
                                        command_id,
                                        "user_input",
                                        tid,
                                        "upstream_unavailable",
                                        err,
                                    ),
                                )
                                .await;
                            }
                        } else {
                            send_json(
                                &out_tx,
                                &CommandAckEvent::rejected(
                                    command_id,
                                    "user_input",
                                    tid.clone(),
                                    "turn_not_active",
                                    format!("Turn is not active: {tid}"),
                                ),
                            )
                            .await;
                        }
                    }
                    ClientCommand::SubmitUserReply {
                        turn_id,
                        text,
                        answers,
                        command_id,
                    } => {
                        let tid = turn_id.trim().to_string();
                        if tid.is_empty() {
                            send_json(
                                &out_tx,
                                &ProtocolErrorEvent::new(
                                    "missing_turn_id",
                                    "Missing turn_id.",
                                    false,
                                    "",
                                    "",
                                ),
                            )
                            .await;
                            continue;
                        }
                        if state.coordinator.is_active_native_turn(&tid).await {
                            let accepted = state
                                .coordinator
                                .submit_user_reply(&tid, text, answers, &command_id)
                                .await;
                            let ack = if accepted {
                                CommandAckEvent::ok(command_id, "submit_user_reply", tid)
                            } else {
                                CommandAckEvent::rejected(
                                    command_id,
                                    "submit_user_reply",
                                    tid.clone(),
                                    "turn_not_waiting_input",
                                    format!("Turn {tid} is not awaiting a user reply."),
                                )
                            };
                            send_json(&out_tx, &ack).await;
                        } else if upstream.is_some()
                            || state
                                .coordinator
                                .is_turn_active_in_other_worker(
                                    &state.core.paths,
                                    &user.id,
                                    user.is_admin(),
                                    &tid,
                                )
                                .await
                        {
                            if let Err(err) = ensure_and_forward_upstream(
                                &mut upstream,
                                &state.original,
                                &target,
                                &client_headers,
                                &out_tx,
                                raw,
                            )
                            .await
                            {
                                send_json(
                                    &out_tx,
                                    &CommandAckEvent::rejected(
                                        command_id,
                                        "submit_user_reply",
                                        tid,
                                        "upstream_unavailable",
                                        err,
                                    ),
                                )
                                .await;
                            }
                        } else {
                            send_json(
                                &out_tx,
                                &CommandAckEvent::rejected(
                                    command_id,
                                    "submit_user_reply",
                                    tid.clone(),
                                    "turn_not_waiting_input",
                                    format!("Turn {tid} is not awaiting a user reply."),
                                ),
                            )
                            .await;
                        }
                    }
                    ClientCommand::Regenerate {
                        session_id,
                        overrides,
                    } => {
                        let sid = session_id.trim().to_string();
                        if sid.is_empty() {
                            send_json(
                                &out_tx,
                                &ProtocolErrorEvent::new(
                                    "missing_session_id",
                                    "Missing session_id.",
                                    false,
                                    "",
                                    "",
                                ),
                            )
                            .await;
                            continue;
                        }
                        match state
                            .coordinator
                            .regenerate_last_turn(
                                state.core.paths.clone(),
                                user.id.clone(),
                                user.is_admin(),
                                sid.clone(),
                                &overrides,
                            )
                            .await
                        {
                            Ok(RegenerateOutcome::Native { turn_id, .. }) => {
                                start_native_subscription(
                                    &mut subscriptions,
                                    turn_id.clone(),
                                    &state,
                                    &user,
                                    turn_id,
                                    0,
                                    &out_tx,
                                )
                                .await;
                            }
                            Ok(RegenerateOutcome::FallbackPython) => {
                                if state.original.is_standalone() {
                                    send_json(
                                        &out_tx,
                                        &ProtocolErrorEvent::new(
                                            "regenerate_rejected",
                                            "Cannot regenerate turn: active LLM model or context is not supported in standalone Rust mode.",
                                            false,
                                            sid,
                                            "",
                                        ),
                                    )
                                    .await;
                                    continue;
                                }
                                if let Err(err) = ensure_and_forward_upstream(
                                    &mut upstream,
                                    &state.original,
                                    &target,
                                    &client_headers,
                                    &out_tx,
                                    raw,
                                )
                                .await
                                {
                                    send_json(
                                        &out_tx,
                                        &ProtocolErrorEvent::new(
                                            "regenerate_rejected",
                                            err,
                                            true,
                                            sid,
                                            "",
                                        ),
                                    )
                                    .await;
                                }
                            }
                            Err(err) => {
                                send_json(
                                    &out_tx,
                                    &ProtocolErrorEvent::new(
                                        "regenerate_rejected",
                                        err,
                                        true,
                                        sid,
                                        "",
                                    ),
                                )
                                .await;
                            }
                        }
                    }
                }
            }
            AxumMessage::Close(_) => break,
            AxumMessage::Ping(payload) => {
                let _ = out_tx.send(AxumMessage::Pong(payload)).await;
            }
            _ => {}
        }
    }

    for (_, handle) in subscriptions {
        handle.abort();
    }
    if let Some(relay) = upstream {
        relay.abort_all();
    }
    drop(out_tx);
    let _ = writer_task.await;
}
