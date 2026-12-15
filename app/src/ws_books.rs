//! Phase 5C Native Book Studio WebSocket (`WS /ws/books`).
//!
//! Matches `deeptutor/api/routers/book.py::book_websocket`:
//! - Auth enforced via `state.core.auth.authenticate_ws` (`?token=`, `dt_token`, `Bearer`).
//! - Client JSON commands:
//!   - `{"type": "subscribe", "book_id": "..."}`
//!   - `{"type": "create", "user_intent": "...", ...}`
//!   - `{"type": "confirm_proposal", "book_id": "...", "proposal": {...}}`
//!   - `{"type": "confirm_spine", "book_id": "...", "spine": {...}, "auto_compile": true}`
//!   - `{"type": "compile_page", "book_id": "...", "page_id": "...", "force": false}`
//!   - `{"type": "regenerate_block", "book_id": "...", "page_id": "...", "block_id": "..."}`
//!   - `{"type": "ping"}`

use axum::extract::ws::{Message as AxumMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequestParts, Request, State};
use axum::http::Uri;
use axum::response::{IntoResponse, Response};
use deeptutor_auth::CurrentUser;
use deeptutor_config::compute_ws_max_size;
use deeptutor_core_routes::book_routes::{
    CompilePagePayload, ConfirmProposalPayload, ConfirmSpinePayload, CreateBookPayload,
    RegenerateBlockPayload, compile_page_sync, confirm_proposal_sync, confirm_spine_sync,
    create_book_sync, regenerate_block_sync,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};

use crate::native_routes::{AppState, unit_killed_to_original};
use crate::original;
use crate::ws_proxy::{self, MAX_WS_PAYLOAD_BYTES};

fn extract_query_token(uri: &Uri) -> Option<String> {
    let query = uri.query()?;
    for pair in query.split('&') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        if k == "token" && !v.is_empty() {
            return Some(v.to_string());
        }
    }
    None
}

pub async fn route_books_ws(State(state): State<AppState>, req: Request) -> Response {
    if unit_killed_to_original("BOOKS")
        || state.core.auth.pocketbase_enabled()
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
            handle_books_ws_session(socket, state, user).await;
        })
}

async fn send_json(
    sink: &mut futures_util::stream::SplitSink<WebSocket, AxumMessage>,
    val: &Value,
) -> bool {
    let Ok(txt) = serde_json::to_string(val) else {
        return false;
    };
    sink.send(AxumMessage::Text(txt.into())).await.is_ok()
}

async fn handle_books_ws_session(socket: WebSocket, state: AppState, user: CurrentUser) {
    let (mut sink, mut stream) = socket.split();
    let book_dir = state
        .core
        .paths
        .book_dir_for_user(&user.id, user.is_admin());

    while let Some(item) = stream.next().await {
        let raw = match item {
            Ok(AxumMessage::Text(t)) => t.to_string(),
            Ok(AxumMessage::Close(_)) | Err(_) => break,
            Ok(_) => continue,
        };
        let data: Value = match serde_json::from_str(&raw) {
            Ok(v) => v,
            Err(err) => {
                if !send_json(
                    &mut sink,
                    &json!({ "type": "error", "content": format!("Bad message: {err}") }),
                )
                .await
                {
                    break;
                }
                continue;
            }
        };
        let msg_type = data["type"].as_str().unwrap_or("").trim().to_string();
        if msg_type.is_empty() {
            if !send_json(
                &mut sink,
                &json!({ "type": "error", "content": "Missing 'type' field" }),
            )
            .await
            {
                break;
            }
            continue;
        }

        match msg_type.as_str() {
            "ping" => {
                if !send_json(&mut sink, &json!({ "type": "pong" })).await {
                    break;
                }
            }
            "subscribe" => {
                let bid = data["book_id"].as_str().unwrap_or("").trim();
                if bid.is_empty() {
                    let _ = send_json(
                        &mut sink,
                        &json!({ "type": "error", "content": "Missing book_id" }),
                    )
                    .await;
                } else {
                    let _ = send_json(&mut sink, &json!({ "type": "subscribed", "book_id": bid }))
                        .await;
                }
            }
            "create" => {
                let payload: CreateBookPayload = serde_json::from_value(data).unwrap_or_default();
                let bdir = book_dir.clone();
                let _ = send_json(
                    &mut sink,
                    &json!({ "type": "stage_start", "stage": "ideation" }),
                )
                .await;
                let res =
                    tokio::task::spawn_blocking(move || create_book_sync(&bdir, payload)).await;
                match res {
                    Ok(Ok(val)) => {
                        let _ = send_json(
                            &mut sink,
                            &json!({ "type": "result", "action": "create", "data": val }),
                        )
                        .await;
                    }
                    Ok(Err((_, msg))) => {
                        let _ =
                            send_json(&mut sink, &json!({ "type": "error", "content": msg })).await;
                    }
                    Err(e) => {
                        let _ = send_json(
                            &mut sink,
                            &json!({ "type": "error", "content": format!("Join error: {e}") }),
                        )
                        .await;
                    }
                }
            }
            "confirm_proposal" => match serde_json::from_value::<ConfirmProposalPayload>(data) {
                Ok(payload) => {
                    let bdir = book_dir.clone();
                    let _ = send_json(
                        &mut sink,
                        &json!({ "type": "stage_start", "stage": "spine" }),
                    )
                    .await;
                    match tokio::task::spawn_blocking(move || confirm_proposal_sync(&bdir, payload))
                        .await
                    {
                        Ok(Ok(val)) => {
                            let _ = send_json(&mut sink, &json!({ "type": "result", "action": "confirm_proposal", "data": val })).await;
                        }
                        Ok(Err((_, msg))) => {
                            let _ =
                                send_json(&mut sink, &json!({ "type": "error", "content": msg }))
                                    .await;
                        }
                        Err(e) => {
                            let _ = send_json(
                                &mut sink,
                                &json!({ "type": "error", "content": format!("Join error: {e}") }),
                            )
                            .await;
                        }
                    }
                }
                Err(e) => {
                    let _ = send_json(&mut sink, &json!({ "type": "error", "content": format!("Invalid confirm_proposal: {e}") })).await;
                }
            },
            "confirm_spine" => match serde_json::from_value::<ConfirmSpinePayload>(data) {
                Ok(payload) => {
                    let bdir = book_dir.clone();
                    let _ = send_json(
                        &mut sink,
                        &json!({ "type": "stage_start", "stage": "compile" }),
                    )
                    .await;
                    match tokio::task::spawn_blocking(move || confirm_spine_sync(&bdir, payload))
                        .await
                    {
                        Ok(Ok(val)) => {
                            let _ = send_json(&mut sink, &json!({ "type": "result", "action": "confirm_spine", "data": val })).await;
                        }
                        Ok(Err((_, msg))) => {
                            let _ =
                                send_json(&mut sink, &json!({ "type": "error", "content": msg }))
                                    .await;
                        }
                        Err(e) => {
                            let _ = send_json(
                                &mut sink,
                                &json!({ "type": "error", "content": format!("Join error: {e}") }),
                            )
                            .await;
                        }
                    }
                }
                Err(e) => {
                    let _ = send_json(&mut sink, &json!({ "type": "error", "content": format!("Invalid confirm_spine: {e}") })).await;
                }
            },
            "compile_page" => {
                match serde_json::from_value::<CompilePagePayload>(data) {
                    Ok(payload) => {
                        let bdir = book_dir.clone();
                        match tokio::task::spawn_blocking(move || compile_page_sync(&bdir, payload))
                            .await
                        {
                            Ok(Ok(val)) => {
                                let _ = send_json(&mut sink, &json!({ "type": "result", "action": "compile_page", "data": val })).await;
                            }
                            Ok(Err((_, msg))) => {
                                let _ = send_json(
                                    &mut sink,
                                    &json!({ "type": "error", "content": msg }),
                                )
                                .await;
                            }
                            Err(e) => {
                                let _ = send_json(&mut sink, &json!({ "type": "error", "content": format!("Join error: {e}") })).await;
                            }
                        }
                    }
                    Err(e) => {
                        let _ = send_json(&mut sink, &json!({ "type": "error", "content": format!("Invalid compile_page: {e}") })).await;
                    }
                }
            }
            "regenerate_block" => match serde_json::from_value::<RegenerateBlockPayload>(data) {
                Ok(payload) => {
                    let bdir = book_dir.clone();
                    match tokio::task::spawn_blocking(move || regenerate_block_sync(&bdir, payload))
                        .await
                    {
                        Ok(Ok(val)) => {
                            let _ = send_json(&mut sink, &json!({ "type": "result", "action": "regenerate_block", "data": val })).await;
                        }
                        Ok(Err((_, msg))) => {
                            let _ =
                                send_json(&mut sink, &json!({ "type": "error", "content": msg }))
                                    .await;
                        }
                        Err(e) => {
                            let _ = send_json(
                                &mut sink,
                                &json!({ "type": "error", "content": format!("Join error: {e}") }),
                            )
                            .await;
                        }
                    }
                }
                Err(e) => {
                    let _ = send_json(&mut sink, &json!({ "type": "error", "content": format!("Invalid regenerate_block: {e}") })).await;
                }
            },
            other => {
                let _ = send_json(
                    &mut sink,
                    &json!({ "type": "error", "content": format!("Unsupported book action: {other}") }),
                )
                .await;
            }
        }
    }
    let _ = sink.close().await;
}
