//! Phase A end-to-end integration tests for `AgentWechatAdapter` and `AgentWechatClient`
//! against a local mock Axum `wx serve` daemon.

use std::convert::Infallible;
use std::fs;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::extract::{Multipart, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::routing::{get, post};
use axum::{Json, Router};
use deeptutor_partners::PartnerError;
use deeptutor_partners::adapter::BoxFuture;
use deeptutor_partners::adapters::agent_wechat::AgentWechatClient;
use deeptutor_partners::protocol::{
    AttachmentKind, ChannelAccountConfig, ChannelAttachment, InboundMessage, OutboundReply,
};
use deeptutor_partners::router::OrchestratorCallback;
use deeptutor_partners::runtime::{ChannelSupervisor, SupervisorTuning};
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::broadcast;

#[derive(Default)]
struct MockWxState {
    messages: Mutex<std::collections::HashMap<String, Value>>,
    sent_payloads: Mutex<Vec<(String, Value)>>,
    uploaded_files: Mutex<Vec<(String, usize)>>,
    acked_cursors: Mutex<Vec<String>>,
    transfer_triggered: Mutex<bool>,
}

async fn spawn_mock_wx_hub(
    state: Arc<MockWxState>,
    sse_tx: broadcast::Sender<(String, String)>,
) -> String {
    let app = Router::new()
        .route(
            "/v1/accounts",
            get(|| async {
                Json(json!({
                    "accounts": [{
                        "id": "bot_acc_1",
                        "authentication": "logged_in",
                        "connection": "connected"
                    }]
                }))
            }),
        )
        .route(
            "/v1/accounts/{a}",
            get(|Path(a): Path<String>| async move {
                Json(json!({
                    "id": a,
                    "authentication": "logged_in",
                    "connection": "connected"
                }))
            }),
        )
        .route(
            "/v1/accounts/{a}/events/stream",
            get({
                let tx = sse_tx.clone();
                move || {
                    let rx = tx.subscribe();
                    async move {
                        let stream = futures_util::stream::unfold(rx, |mut r| async move {
                            match r.recv().await {
                                Ok((id, data)) => Some((
                                    Ok::<Event, Infallible>(Event::default().id(id).data(data)),
                                    r,
                                )),
                                Err(_) => None,
                            }
                        });
                        Sse::new(stream).keep_alive(KeepAlive::default())
                    }
                }
            }),
        )
        .route(
            "/v1/accounts/{a}/consumers/{consumer}/ack",
            post(
                |State(st): State<Arc<MockWxState>>, Json(body): Json<Value>| async move {
                    if let Some(c) = body.get("cursor").and_then(Value::as_str) {
                        st.acked_cursors.lock().unwrap().push(c.to_string());
                    }
                    Json(json!({ "ok": true }))
                },
            ),
        )
        .route(
            "/v1/accounts/{a}/messages/{id}",
            get(
                |State(st): State<Arc<MockWxState>>, Path((_a, id)): Path<(String, String)>| async move {
                    let map = st.messages.lock().unwrap();
                    match map.get(&id) {
                        Some(v) => (StatusCode::OK, Json(v.clone())).into_response(),
                        None => (StatusCode::NOT_FOUND, Json(json!({ "error": "not_found" })))
                            .into_response(),
                    }
                },
            ),
        )
        .route(
            "/v1/accounts/{a}/messages/{id}/transcript",
            post(|| async {
                Json(json!({
                    "provider": "wechat",
                    "status": "done",
                    "text": "请帮我出三道高三导数压轴题"
                }))
            }),
        )
        .route(
            "/v1/accounts/{a}/messages/{id}/article",
            get(|| async {
                Json(json!({
                    "title": "导数压轴题核心方法总结",
                    "accountName": "高中数学研习社",
                    "author": "张老师",
                    "markdown": "## 核心思路\n\n利用洛必达与隐零点放缩。"
                }))
            }),
        )
        .route(
            "/v1/accounts/{a}/messages/{id}/media",
            get(
                |State(st): State<Arc<MockWxState>>, Path((a, id)): Path<(String, String)>| async move {
                    if id == "msg_pdf_1" && !*st.transfer_triggered.lock().unwrap() {
                        return Json(json!([{
                            "id": "asset_pdf_1",
                            "advertisedByteLength": 2048,
                            "contentUrl": null,
                            "actualVariant": null
                        }]));
                    }
                    let (asset_id, mime, variant) = if id == "msg_img_1" {
                        ("asset_img_1", "image/png", "original")
                    } else {
                        ("asset_pdf_1", "application/pdf", "original")
                    };
                    Json(json!([{
                        "id": asset_id,
                        "contentType": mime,
                        "actualVariant": variant,
                        "contentUrl": format!("/v1/accounts/{a}/media/{asset_id}/content")
                    }]))
                },
            ),
        )
        .route(
            "/v1/accounts/{a}/messages/{id}/media-transfers",
            post(|State(st): State<Arc<MockWxState>>| async move {
                *st.transfer_triggered.lock().unwrap() = true;
                (
                    StatusCode::ACCEPTED,
                    Json(json!({ "id": "job_dl_1", "state": "available" })),
                )
            }),
        )
        .route(
            "/v1/accounts/{a}/media-jobs/{job_id}",
            get(|| async { Json(json!({ "id": "job_dl_1", "state": "available" })) }),
        )
        .route(
            "/v1/accounts/{a}/media/{asset_id}/content",
            get(|Path((_a, asset_id)): Path<(String, String)>| async move {
                if asset_id == "asset_img_1" {
                    let png_bytes: Vec<u8> = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 1, 2, 3];
                    (StatusCode::OK, [("content-type", "image/png")], png_bytes).into_response()
                } else {
                    let pdf_bytes = b"%PDF-1.4\n1 0 obj <<>> endobj\n%%EOF".to_vec();
                    (
                        StatusCode::OK,
                        [("content-type", "application/pdf")],
                        pdf_bytes,
                    )
                        .into_response()
                }
            }),
        )
        .route(
            "/v1/accounts/{a}/uploads",
            post(
                |State(st): State<Arc<MockWxState>>, mut mp: Multipart| async move {
                    let mut fname = "upload.bin".to_string();
                    let mut size = 0usize;
                    while let Ok(Some(field)) = mp.next_field().await {
                        if let Some(n) = field.file_name() {
                            fname = n.to_string();
                        }
                        if let Ok(bytes) = field.bytes().await {
                            size = bytes.len();
                        }
                    }
                    st.uploaded_files.lock().unwrap().push((fname.clone(), size));
                    (
                        StatusCode::CREATED,
                        Json(json!({
                            "id": "src_voice_001",
                            "name": fname,
                            "byteLength": size,
                            "mediaType": "audio/mpeg",
                            "sha256": "deadbeef"
                        })),
                    )
                },
            ),
        )
        .route(
            "/v1/accounts/{a}/sends",
            post(
                |State(st): State<Arc<MockWxState>>, headers: HeaderMap, Json(body): Json<Value>| async move {
                    let idemp = headers
                        .get("idempotency-key")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    st.sent_payloads.lock().unwrap().push((idemp, body));
                    (
                        StatusCode::ACCEPTED,
                        Json(json!({ "id": "send_001", "state": "accepted" })),
                    )
                },
            ),
        )
        .route(
            "/v1/accounts/{a}/auth/login",
            post(|| async {
                (
                    StatusCode::ACCEPTED,
                    Json(json!({
                        "id": "op_login_1",
                        "kind": "login",
                        "state": "awaiting_scan",
                        "result": { "qrAvailable": true }
                    })),
                )
            }),
        )
        .route(
            "/v1/accounts/{a}/account-operations/{op_id}",
            get(|Path((_a, op_id)): Path<(String, String)>| async move {
                Json(json!({
                    "id": op_id,
                    "kind": "login",
                    "state": "awaiting_scan",
                    "result": { "qrAvailable": true }
                }))
            }),
        )
        .route(
            "/v1/accounts/{a}/account-operations/{op_id}/qr",
            get(|| async {
                let png = vec![0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A];
                (StatusCode::OK, [("content-type", "image/png")], png)
            }),
        )
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

struct RecordingOrchestrator {
    received: Arc<Mutex<Vec<InboundMessage>>>,
    reply_mp3: PathBuf,
}

use std::path::PathBuf;

impl OrchestratorCallback for RecordingOrchestrator {
    fn handle_inbound(&self, msg: InboundMessage) -> BoxFuture<'_, Result<String, PartnerError>> {
        Box::pin(async move { Ok(format!("reply: {}", msg.text())) })
    }

    fn handle_inbound_rich(
        &self,
        msg: InboundMessage,
    ) -> BoxFuture<'_, Result<OutboundReply, PartnerError>> {
        let is_voice = msg.is_voice_origin();
        let reply_text = format!("AI导师已收到：{}", msg.text());
        let mp3_path = self.reply_mp3.clone();
        self.received.lock().unwrap().push(msg);
        Box::pin(async move {
            let mut atts = Vec::new();
            if is_voice {
                atts.push(ChannelAttachment {
                    kind: AttachmentKind::Audio,
                    local_path: mp3_path.display().to_string(),
                    filename: "reply.mp3".to_string(),
                    mime_type: "audio/mpeg".to_string(),
                    size_bytes: 16,
                    source_url: None,
                    asset_id: None,
                });
            }
            Ok(OutboundReply::with_attachments(reply_text, atts))
        })
    }
}

#[tokio::test]
async fn agent_wechat_e2e_voice_photo_merge_pdf_and_article() {
    let tmp = TempDir::new().unwrap();
    let reply_mp3 = tmp.path().join("tts_reply.mp3");
    fs::write(&reply_mp3, b"ID3-fake-mp3-audio").unwrap();

    let state = Arc::new(MockWxState::default());
    {
        let mut msgs = state.messages.lock().unwrap();
        msgs.insert(
            "msg_voice_1".into(),
            json!({
                "id": "msg_voice_1",
                "threadId": "wxid_owner_01",
                "senderId": "wxid_owner_01",
                "direction": "incoming",
                "type": 34,
                "body": null
            }),
        );
        msgs.insert(
            "msg_img_1".into(),
            json!({
                "id": "msg_img_1",
                "threadId": "wxid_owner_01",
                "senderId": "wxid_owner_01",
                "direction": "incoming",
                "type": 3,
                "body": null
            }),
        );
        msgs.insert(
            "msg_caption_1".into(),
            json!({
                "id": "msg_caption_1",
                "threadId": "wxid_owner_01",
                "senderId": "wxid_owner_01",
                "direction": "incoming",
                "type": 1,
                "body": "请讲一下第3题"
            }),
        );
        msgs.insert(
            "msg_pdf_1".into(),
            json!({
                "id": "msg_pdf_1",
                "threadId": "wxid_owner_01",
                "senderId": "wxid_owner_01",
                "direction": "incoming",
                "type": 49,
                "appMessageType": 6,
                "fileName": "人教版高三数学.pdf",
                "body": "人教版高三数学.pdf"
            }),
        );
        msgs.insert(
            "msg_article_1".into(),
            json!({
                "id": "msg_article_1",
                "threadId": "wxid_owner_01",
                "senderId": "wxid_owner_01",
                "direction": "incoming",
                "type": 49,
                "appMessageType": 5,
                "link": {
                    "title": "导数压轴题核心方法总结",
                    "url": "https://mp.weixin.qq.com/s/test123",
                    "sourceName": "高中数学研习社"
                }
            }),
        );
    }

    let (sse_tx, _) = broadcast::channel::<(String, String)>(32);
    let hub_url = spawn_mock_wx_hub(state.clone(), sse_tx.clone()).await;

    let sup = ChannelSupervisor::with_tuning(
        deeptutor_partners::registry::ChannelRegistry::with_defaults(),
        SupervisorTuning {
            reconnect_initial_ms: 50,
            reconnect_max_ms: 200,
            healthy_reset_ms: 1000,
            outbound_max_retries: 2,
            outbound_retry_base_ms: 20,
        },
    );
    let received = Arc::new(Mutex::new(Vec::new()));
    let orch = Arc::new(RecordingOrchestrator {
        received: received.clone(),
        reply_mp3,
    });

    let cfg = ChannelAccountConfig::from_partner_channel(
        "tutor_wx",
        "agent_wechat",
        json!({
            "enabled": true,
            "hub_url": hub_url,
            "hub_token": "scoped-token-read-send-media",
            "wechat_account_id": "bot_acc_1",
            "account_mode": "dual_bot",
            "require_allowlist": true,
            "allow_from": ["wxid_owner_01"],
            "image_caption_debounce_ms": 400,
            "staging_dir": tmp.path().display().to_string()
        }),
    );

    sup.start_partner("tutor_wx".into(), vec![cfg], orch);

    // Wait for SSE connection to establish.
    for _ in 0..40 {
        if sup
            .status_snapshot("tutor_wx")
            .and_then(|s| s.channels.get("agent_wechat").map(|h| h.connected))
            .unwrap_or(false)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // 1. Outgoing event must be ignored in dual_bot mode.
    let _ = sse_tx.send((
        "100".into(),
        json!({
            "cursor": "100",
            "kind": "message.committed",
            "data": { "direction": "outgoing", "origin": "live", "messageId": "msg_caption_1", "threadId": "wxid_owner_01" }
        })
        .to_string(),
    ));

    // 2. Voice message -> native WeChat transcription -> text + MP3 voice note reply!
    let _ = sse_tx.send((
        "101".into(),
        json!({
            "cursor": "101",
            "kind": "message.committed",
            "data": { "direction": "incoming", "origin": "live", "messageId": "msg_voice_1", "threadId": "wxid_owner_01" }
        })
        .to_string(),
    ));

    // 3. Snap-a-problem-photo followed quickly by caption text -> merged into ONE turn!
    let _ = sse_tx.send((
        "102".into(),
        json!({
            "cursor": "102",
            "kind": "message.committed",
            "data": { "direction": "incoming", "origin": "live", "messageId": "msg_img_1", "threadId": "wxid_owner_01" }
        })
        .to_string(),
    ));
    tokio::time::sleep(Duration::from_millis(80)).await;
    let _ = sse_tx.send((
        "103".into(),
        json!({
            "cursor": "103",
            "kind": "message.committed",
            "data": { "direction": "incoming", "origin": "live", "messageId": "msg_caption_1", "threadId": "wxid_owner_01" }
        })
        .to_string(),
    ));

    // 4. PDF file + Official Account Markdown article.
    let _ = sse_tx.send((
        "104".into(),
        json!({
            "cursor": "104",
            "kind": "message.committed",
            "data": { "direction": "incoming", "origin": "live", "messageId": "msg_pdf_1", "threadId": "wxid_owner_01" }
        })
        .to_string(),
    ));
    let _ = sse_tx.send((
        "105".into(),
        json!({
            "cursor": "105",
            "kind": "message.committed",
            "data": { "direction": "incoming", "origin": "live", "messageId": "msg_article_1", "threadId": "wxid_owner_01" }
        })
        .to_string(),
    ));

    // Wait for all 4 logical turns to finish processing.
    for _ in 0..80 {
        if received.lock().unwrap().len() >= 4 && state.sent_payloads.lock().unwrap().len() >= 5 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let got = received.lock().unwrap().clone();
    assert_eq!(
        got.len(),
        4,
        "Expected 4 inbound turns (voice, merged img+text, pdf, article)"
    );

    // Verify turn 1: voice transcript
    assert!(got[0].is_voice_origin());
    assert!(got[0].text().contains("高三导数压轴题"));

    // Verify turn 2: merged photo + caption text
    assert_eq!(got[1].text(), "请讲一下第3题");
    let img_atts = got[1].attachments();
    assert_eq!(img_atts.len(), 1);
    assert_eq!(img_atts[0].kind, AttachmentKind::Image);
    assert!(
        fs::read(&img_atts[0].local_path)
            .unwrap()
            .starts_with(b"\x89PNG")
    );

    // Verify turn 3: PDF downloaded via media-transfers
    let pdf_atts = got[2].attachments();
    assert_eq!(pdf_atts.len(), 1);
    assert_eq!(pdf_atts[0].kind, AttachmentKind::File);
    assert_eq!(pdf_atts[0].filename, "人教版高三数学.pdf");
    assert!(
        fs::read(&pdf_atts[0].local_path)
            .unwrap()
            .starts_with(b"%PDF-1.4")
    );

    // Verify turn 4: Official Account article saved as Markdown with frontmatter
    let art_atts = got[3].attachments();
    assert_eq!(art_atts.len(), 1);
    assert_eq!(art_atts[0].kind, AttachmentKind::ArticleMarkdown);
    let md_content = fs::read_to_string(&art_atts[0].local_path).unwrap();
    assert!(md_content.contains("导数压轴题核心方法总结"));
    assert!(md_content.contains("洛必达与隐零点放缩"));

    // Verify outbound sends: all carry Idempotency-Key + MP3 upload + native voice note send!
    let sends = state.sent_payloads.lock().unwrap().clone();
    assert!(
        sends.iter().all(|(k, _)| !k.is_empty()),
        "Every send must carry Idempotency-Key"
    );
    assert!(
        sends.iter().any(
            |(_, b)| b.get("kind").and_then(Value::as_str) == Some("voice")
                && b.get("sourceId").and_then(Value::as_str) == Some("src_voice_001")
        ),
        "Voice reply must upload MP3 and send kind=voice"
    );
    assert_eq!(state.uploaded_files.lock().unwrap().len(), 1);

    // Verify auth_required SSE surfaces setup_state for WebUI QR re-login.
    let _ = sse_tx.send((
        "106".into(),
        json!({
            "cursor": "106",
            "kind": "account.connection",
            "data": { "state": "auth_required", "serviceCode": -13 }
        })
        .to_string(),
    ));
    tokio::time::sleep(Duration::from_millis(120)).await;
    let snap = sup.status_snapshot("tutor_wx").unwrap();
    let health = snap.channels.get("agent_wechat").unwrap();
    assert_eq!(
        health.setup_state.as_ref().map(|s| s.status.as_str()),
        Some("action_required")
    );

    // Verify login & QR PNG proxy client.
    let client = AgentWechatClient::new(&hub_url, "scoped-token").unwrap();
    let op = client.start_login("bot_acc_1", true).await.unwrap();
    assert_eq!(op.state, "awaiting_scan");
    assert!(op.qr_available);
    let qr_png = client
        .fetch_login_qr_png("bot_acc_1", &op.id)
        .await
        .unwrap();
    assert!(qr_png.starts_with(b"\x89PNG"));

    sup.stop_partner("tutor_wx");
}

#[tokio::test]
async fn agent_wechat_fail_closed_allowlist_blocks_stranger_and_surfaces_wxid() {
    let tmp = TempDir::new().unwrap();
    let state = Arc::new(MockWxState::default());
    state.messages.lock().unwrap().insert(
        "msg_stranger_1".into(),
        json!({
            "id": "msg_stranger_1",
            "threadId": "wxid_stranger_99",
            "senderId": "wxid_stranger_99",
            "direction": "incoming",
            "type": 1,
            "body": "hello stranger"
        }),
    );

    let (sse_tx, _) = broadcast::channel::<(String, String)>(8);
    let hub_url = spawn_mock_wx_hub(state.clone(), sse_tx.clone()).await;

    let sup = ChannelSupervisor::with_defaults();
    let received = Arc::new(Mutex::new(Vec::new()));
    let orch = Arc::new(RecordingOrchestrator {
        received: received.clone(),
        reply_mp3: tmp.path().join("unused.mp3"),
    });

    let cfg = ChannelAccountConfig::from_partner_channel(
        "tutor_locked",
        "agent_wechat",
        json!({
            "enabled": true,
            "hub_url": hub_url,
            "hub_token": "scoped-token",
            "wechat_account_id": "bot_acc_1",
            "account_mode": "dual_bot",
            "require_allowlist": true,
            "allow_from": [],
            "staging_dir": tmp.path().display().to_string()
        }),
    );
    sup.start_partner("tutor_locked".into(), vec![cfg], orch);

    for _ in 0..40 {
        if sup
            .status_snapshot("tutor_locked")
            .and_then(|s| s.channels.get("agent_wechat").map(|h| h.connected))
            .unwrap_or(false)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = sse_tx.send((
        "200".into(),
        json!({
            "cursor": "200",
            "kind": "message.committed",
            "data": { "direction": "incoming", "origin": "live", "messageId": "msg_stranger_1", "threadId": "wxid_stranger_99" }
        })
        .to_string(),
    ));
    tokio::time::sleep(Duration::from_millis(180)).await;

    // Must NOT forward stranger message to orchestrator or reply!
    assert!(received.lock().unwrap().is_empty());
    assert!(state.sent_payloads.lock().unwrap().is_empty());

    // Must surface blocked wxid_stranger_99 in setup_state so owner can copy-paste into allow_from.
    let snap = sup.status_snapshot("tutor_locked").unwrap();
    let msg = snap
        .channels
        .get("agent_wechat")
        .and_then(|h| h.setup_state.as_ref())
        .map(|s| s.message.clone())
        .unwrap_or_default();
    assert!(
        msg.contains("wxid_stranger_99"),
        "Expected blocked wxid surfaced in setup_state, got: {msg}"
    );

    sup.stop_partner("tutor_locked");
}
