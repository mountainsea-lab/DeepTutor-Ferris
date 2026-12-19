//! Phase 2 Domestic IM End-to-End Tests:
//! 1. Feishu (pbbp2 Protobuf WS + multi-part reassembly + AES-CBC + Card 2.0 + PATCH streaming)
//! 2. DingTalk (Stream Mode WS + PING/CALLBACK ACK + sessionWebhook + OpenAPI v1.0 + HMAC webhook)
//! 3. WeCom (AI Bot WS subscribe/welcome/stream reply + Corp App AES-256-CBC 32-byte PKCS#7 XML)
//! 4. Weixin (iLink QR login + scaned_but_redirect + getupdates long-poll + sendmessage context_token)
//! 5. QQ (OpenAPI v2 OAuth2 + /gateway + OP 10/2/0 WS Dispatch + C2C & Group passive replies)

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::{Message as AxumWsMsg, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::routing::{get, patch, post};
use base64::Engine as _;
use deeptutor_partners::PartnerError;
use deeptutor_partners::adapter::{BoxFuture, ChannelAdapter, WebhookOutcome};
use deeptutor_partners::adapters::dingtalk::DingTalkAdapter;
use deeptutor_partners::adapters::feishu::{
    FEISHU_METHOD_DATA, FeishuAdapter, FeishuWsFrame, FeishuWsHeader, feishu_decrypt_event,
    feishu_encrypt_event,
};
use deeptutor_partners::adapters::qq::QQ_DEFAULT_INTENTS;
use deeptutor_partners::adapters::wecom::{WeComAdapter, wecom_decrypt, wecom_encrypt};
use deeptutor_partners::adapters::weixin::{WeixinQrClient, WeixinQrOutcome};
use deeptutor_partners::domestic::DomesticImClient;
use deeptutor_partners::protocol::{
    ChannelAccountConfig, ChannelConnectionState, InboundMessage, MessageReceipt, OutboundMessage,
    now_unix_secs,
};
use deeptutor_partners::router::OrchestratorCallback;
use deeptutor_partners::runtime::ChannelSupervisor;
use serde_json::{Value, json};
use sha1::{Digest as _, Sha1};
use tokio::net::TcpListener;
use tokio::sync::Mutex as AsyncMutex;

struct SimpleEchoOrch;

impl OrchestratorCallback for SimpleEchoOrch {
    fn handle_inbound(&self, msg: InboundMessage) -> BoxFuture<'_, Result<String, PartnerError>> {
        Box::pin(async move { Ok(format!("Tutor[{}]: {}", msg.channel_id, msg.text())) })
    }
}

// ── 1. Feishu E2E ────────────────────────────────────────────────────────

#[tokio::test]
async fn feishu_protobuf_codec_aes_and_ws_streaming_card_e2e() {
    // A. Pure-Rust pbbp2 Protobuf roundtrip
    let sample = FeishuWsFrame {
        seq_id: 42,
        log_id: 9001,
        service: 7,
        method: FEISHU_METHOD_DATA,
        headers: vec![
            FeishuWsHeader {
                key: "type".into(),
                value: "event".into(),
            },
            FeishuWsHeader {
                key: "message_id".into(),
                value: "m_pb_1".into(),
            },
        ],
        payload_encoding: "json".into(),
        payload_type: "application/json".into(),
        payload: br#"{"hello":"feishu"}"#.to_vec(),
        log_id_new: "log-new-9".into(),
    };
    let encoded = sample.encode();
    let decoded = FeishuWsFrame::decode(&encoded).unwrap();
    assert_eq!(decoded, sample);

    // B. AES-256-CBC encrypt_key webhook decryption
    let enc_key = "feishu-test-encrypt-key";
    let chal_plain = json!({
        "type": "url_verification",
        "token": "v_tok_1",
        "challenge": "chal_aes_ok"
    })
    .to_string();
    let cipher = feishu_encrypt_event(enc_key, &chal_plain).unwrap();
    assert_eq!(feishu_decrypt_event(enc_key, &cipher).unwrap(), chal_plain);

    let hook_cfg = ChannelAccountConfig::from_partner_channel(
        "p_fs",
        "feishu",
        json!({
            "enabled": true,
            "encrypt_key": enc_key,
            "verification_token": "v_tok_1"
        }),
    );
    let hook_adapter = FeishuAdapter::from_config(&hook_cfg).unwrap();
    let enc_body = serde_json::to_vec(&json!({ "encrypt": cipher })).unwrap();
    let outcome = hook_adapter
        .handle_webhook(&HashMap::new(), &HashMap::new(), &enc_body)
        .await
        .unwrap();
    match outcome {
        WebhookOutcome::Challenge(v) => assert_eq!(v["challenge"], "chal_aes_ok"),
        other => panic!("expected Feishu challenge, got {other:?}"),
    }

    // C. Live WS Protobuf 2-part frame reassembly + ACK + Card 2.0 reply + PATCH streaming edit
    #[derive(Clone, Default)]
    struct FeishuMock {
        acks: Arc<AsyncMutex<Vec<FeishuWsFrame>>>,
        replies: Arc<AsyncMutex<Vec<Value>>>,
        patches: Arc<AsyncMutex<Vec<Value>>>,
    }
    let st = FeishuMock::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let ws_url = format!("ws://{addr}/ws?service_id=12");

    let ws_url_for_ep = ws_url.clone();
    let app = Router::new()
        .route(
            "/callback/ws/endpoint",
            post(move || {
                let u = ws_url_for_ep.clone();
                async move {
                    axum::Json(json!({
                        "code": 0,
                        "data": { "URL": u, "ClientConfig": { "PingInterval": 60 } }
                    }))
                }
            }),
        )
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|| async {
                axum::Json(json!({
                    "code": 0,
                    "tenant_access_token": "t-fs-live",
                    "expire": 7200
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/messages/{mid}/reply",
            post(
                |State(m): State<FeishuMock>, axum::Json(body): axum::Json<Value>| async move {
                    m.replies.lock().await.push(body);
                    axum::Json(json!({ "code": 0, "data": { "message_id": "om_card_1" } }))
                },
            ),
        )
        .route(
            "/open-apis/im/v1/messages/{mid}",
            patch(
                |State(m): State<FeishuMock>, axum::Json(body): axum::Json<Value>| async move {
                    m.patches.lock().await.push(body);
                    axum::Json(json!({ "code": 0 }))
                },
            ),
        )
        .route(
            "/ws",
            get(|ws: WebSocketUpgrade, State(m): State<FeishuMock>| async move {
                ws.on_upgrade(move |mut socket: WebSocket| async move {
                    let event_json = json!({
                        "schema": "2.0",
                        "header": { "event_type": "im.message.receive_v1" },
                        "event": {
                            "sender": { "sender_type": "user", "sender_id": { "open_id": "ou_alice" } },
                            "message": {
                                "message_id": "om_in_7",
                                "chat_id": "oc_group_1",
                                "chat_type": "group",
                                "message_type": "text",
                                "content": "{\"text\":\"@_user_1 讲一下拉格朗日中值定理\"}"
                            }
                        }
                    })
                    .to_string();
                    let bytes = event_json.as_bytes();
                    let mid = bytes.len() / 2;

                    // Send split across 2 Protobuf fragments (sum=2, seq=0 & seq=1).
                    for (seq, slice) in [(0, &bytes[..mid]), (1, &bytes[mid..])] {
                        let f = FeishuWsFrame {
                            seq_id: (seq + 1) as u64,
                            log_id: 100 + seq as u64,
                            service: 12,
                            method: FEISHU_METHOD_DATA,
                            headers: vec![
                                FeishuWsHeader { key: "type".into(), value: "event".into() },
                                FeishuWsHeader { key: "message_id".into(), value: "frag_1".into() },
                                FeishuWsHeader { key: "sum".into(), value: "2".into() },
                                FeishuWsHeader { key: "seq".into(), value: seq.to_string() },
                            ],
                            payload: slice.to_vec(),
                            ..Default::default()
                        };
                        let _ = socket.send(AxumWsMsg::Binary(f.encode().into())).await;
                    }
                    // Capture ACK frames sent back by FeishuAdapter.
                    while let Some(Ok(msg)) = socket.recv().await {
                        if let AxumWsMsg::Binary(b) = msg
                            && let Ok(ack) = FeishuWsFrame::decode(&b)
                        {
                            m.acks.lock().await.push(ack);
                            if m.acks.lock().await.len() >= 2 {
                                // Keep socket alive until client disconnects cleanly.
                                tokio::time::sleep(Duration::from_secs(5)).await;
                                break;
                            }
                        }
                    }
                })
            }),
        )
        .with_state(st.clone());

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let supervisor = ChannelSupervisor::with_defaults();
    let cfg = ChannelAccountConfig::from_partner_channel(
        "p_feishu",
        "feishu",
        json!({
            "enabled": true,
            "app_id": "cli_123",
            "app_secret": "sec_456",
            "api_base": format!("http://{addr}")
        }),
    );
    supervisor.start_partner("p_feishu".into(), vec![cfg], Arc::new(SimpleEchoOrch));

    for _ in 0..60 {
        if !st.replies.lock().await.is_empty() && st.acks.lock().await.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    assert!(st.acks.lock().await.len() >= 2);
    assert_eq!(st.acks.lock().await[0].payload, br#"{"code":200}"#);
    let replies = st.replies.lock().await;
    assert_eq!(replies.len(), 1);
    assert_eq!(replies[0]["msg_type"], "interactive");
    let card_str = replies[0]["content"].as_str().unwrap();
    assert!(card_str.contains("Tutor[feishu]: 讲一下拉格朗日中值定理"));
    assert!(!card_str.contains("@_user_1"));

    // Verify streaming card PATCH via edit_message.
    let fs_adapter = supervisor.get_adapter("p_feishu", "feishu").unwrap();
    fs_adapter
        .edit_message(
            &MessageReceipt {
                channel_id: "feishu".into(),
                conversation_id: "oc_group_1".into(),
                message_id: "om_card_1".into(),
                sent_at: now_unix_secs(),
            },
            "流式更新后的飞书卡片内容",
        )
        .await
        .unwrap();
    assert_eq!(st.patches.lock().await.len(), 1);
    assert!(
        st.patches.lock().await[0]["content"]
            .as_str()
            .unwrap()
            .contains("流式更新后的飞书卡片内容")
    );

    let snap = supervisor.status_snapshot("p_feishu").unwrap();
    assert_eq!(
        snap.channels["feishu"].state,
        ChannelConnectionState::Connected
    );
    assert_eq!(snap.messages_processed, 1);
    supervisor.stop_partner("p_feishu");
}

// ── 2. DingTalk E2E ──────────────────────────────────────────────────────

#[tokio::test]
async fn dingtalk_stream_mode_ws_ping_callback_session_webhook_and_openapi_e2e() {
    #[derive(Clone, Default)]
    struct DtMock {
        ws_acks: Arc<AsyncMutex<Vec<Value>>>,
        session_replies: Arc<AsyncMutex<Vec<Value>>>,
        openapi_group_replies: Arc<AsyncMutex<Vec<Value>>>,
    }
    let st = DtMock::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let ws_ep = format!("ws://{addr}/stream");
    let session_hook = format!("{base}/session-hook");

    let ws_ep_cl = ws_ep.clone();
    let sh_cl = session_hook.clone();
    let app = Router::new()
        .route(
            "/v1.0/gateway/connections/open",
            post(move || {
                let ep = ws_ep_cl.clone();
                async move { axum::Json(json!({ "endpoint": ep, "ticket": "tk_dt_1" })) }
            }),
        )
        .route(
            "/v1.0/oauth2/accessToken",
            post(|| async { axum::Json(json!({ "accessToken": "dt_tok_1", "expireIn": 7200 })) }),
        )
        .route(
            "/session-hook",
            post(
                |State(m): State<DtMock>, axum::Json(v): axum::Json<Value>| async move {
                    m.session_replies.lock().await.push(v);
                    axum::Json(json!({ "errcode": 0 }))
                },
            ),
        )
        .route(
            "/v1.0/robot/groupMessages/send",
            post(
                |State(m): State<DtMock>, axum::Json(v): axum::Json<Value>| async move {
                    m.openapi_group_replies.lock().await.push(v);
                    axum::Json(json!({ "processQueryKey": "pq_dt_9" }))
                },
            ),
        )
        .route(
            "/stream",
            get(move |ws: WebSocketUpgrade, State(m): State<DtMock>| {
                let sh = sh_cl.clone();
                async move {
                    ws.on_upgrade(move |mut socket: WebSocket| async move {
                        // 1. Send SYSTEM ping frame
                        let ping = json!({
                            "specVersion": "1.0",
                            "type": "SYSTEM",
                            "headers": { "topic": "ping", "messageId": "ping_1" },
                            "data": "{\"opaque\":\"abc\"}"
                        });
                        let _ = socket.send(AxumWsMsg::Text(ping.to_string().into())).await;

                        // 2. Send CALLBACK chatbot message with sessionWebhook
                        let cb_data = json!({
                            "msgId": "dt_m_1",
                            "senderStaffId": "staff_u1",
                            "senderNick": "小明",
                            "conversationType": "1",
                            "conversationId": "cid_1",
                            "text": { "content": "钉钉 Stream 导数题" },
                            "sessionWebhook": sh,
                            "sessionWebhookExpiredTime": (now_unix_secs() + 3600) * 1000
                        });
                        let cb = json!({
                            "specVersion": "1.0",
                            "type": "CALLBACK",
                            "headers": { "topic": "/v1.0/im/bot/messages/get", "messageId": "cb_1" },
                            "data": cb_data.to_string()
                        });
                        let _ = socket.send(AxumWsMsg::Text(cb.to_string().into())).await;

                        while let Some(Ok(msg)) = socket.recv().await {
                            if let AxumWsMsg::Text(t) = msg
                                && let Ok(v) = serde_json::from_str::<Value>(&t)
                            {
                                m.ws_acks.lock().await.push(v);
                                if m.ws_acks.lock().await.len() >= 2 {
                                    tokio::time::sleep(Duration::from_secs(5)).await;
                                    break;
                                }
                            }
                        }
                    })
                }
            }),
        )
        .with_state(st.clone());

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let supervisor = ChannelSupervisor::with_defaults();
    let cfg = ChannelAccountConfig::from_partner_channel(
        "p_dt",
        "dingtalk",
        json!({
            "enabled": true,
            "client_id": "dt_app_key",
            "client_secret": "dt_app_sec",
            "api_base": base
        }),
    );
    supervisor.start_partner("p_dt".into(), vec![cfg], Arc::new(SimpleEchoOrch));

    for _ in 0..60 {
        if !st.session_replies.lock().await.is_empty() && st.ws_acks.lock().await.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    assert!(st.ws_acks.lock().await.len() >= 2);
    assert_eq!(st.session_replies.lock().await.len(), 1);
    assert!(
        st.session_replies.lock().await[0]["markdown"]["text"]
            .as_str()
            .unwrap()
            .contains("Tutor[dingtalk]: 钉钉 Stream 导数题")
    );

    // Also test OpenAPI v1.0 group message fallback (when no sessionWebhook cached for group).
    let dt_adapter = supervisor.get_adapter("p_dt", "dingtalk").unwrap();
    let receipt = dt_adapter
        .send(OutboundMessage::text(
            "dingtalk",
            "default",
            "group:cid_open_9",
            "Group OpenAPI Markdown",
        ))
        .await
        .unwrap();
    assert_eq!(receipt.message_id, "pq_dt_9");
    assert_eq!(st.openapi_group_replies.lock().await.len(), 1);
    assert_eq!(
        st.openapi_group_replies.lock().await[0]["openConversationId"],
        "cid_open_9"
    );

    // Signed incoming webhook verification test.
    let wh_cfg = ChannelAccountConfig::from_partner_channel(
        "p_dt",
        "dingtalk",
        json!({ "enabled": true, "webhook_secret": "DT_SEC_9" }),
    );
    let wh = DingTalkAdapter::from_config(&wh_cfg).unwrap();
    let ts = 1_700_000_000_000i64;
    let sig = DomesticImClient::dingtalk_compute_sign(ts, "DT_SEC_9").unwrap();
    let mut hdrs = HashMap::new();
    hdrs.insert("timestamp".into(), ts.to_string());
    hdrs.insert("sign".into(), sig);
    let body = serde_json::to_vec(&json!({
        "msgId": "wh_1",
        "senderStaffId": "u_wh",
        "conversationType": "1",
        "text": { "content": "Webhook Ping" }
    }))
    .unwrap();
    match wh
        .handle_webhook(&hdrs, &HashMap::new(), &body)
        .await
        .unwrap()
    {
        WebhookOutcome::Message(m) => assert_eq!(m.text(), "Webhook Ping"),
        other => panic!("expected message, got {other:?}"),
    }

    supervisor.stop_partner("p_dt");
}

// ── 3. WeCom E2E ─────────────────────────────────────────────────────────

#[tokio::test]
async fn wecom_aibot_ws_streaming_and_corp_aes_cbc_xml_e2e() {
    // A. AES-256-CBC (32-byte PKCS#7) + Corp App XML webhook verification
    let raw_key = [0x42u8; 32];
    let encoding_aes_key = base64::engine::general_purpose::STANDARD
        .encode(raw_key)
        .trim_end_matches('=')
        .to_string();
    let corp_id = "ww_corp_test";
    let token = "wc_token_1";

    let enc_echo = wecom_encrypt(&encoding_aes_key, corp_id, "echo_verify_99").unwrap();
    assert_eq!(
        wecom_decrypt(&encoding_aes_key, corp_id, &enc_echo).unwrap(),
        "echo_verify_99"
    );
    assert!(wecom_decrypt(&encoding_aes_key, "wrong_corp", &enc_echo).is_err());

    let compute_sha1 = |ts: &str, nonce: &str, enc: &str| -> String {
        let mut parts = [token, ts, nonce, enc];
        parts.sort_unstable();
        let digest = Sha1::digest(parts.concat().as_bytes());
        digest.iter().map(|b| format!("{b:02x}")).collect()
    };

    let corp_cfg = ChannelAccountConfig::from_partner_channel(
        "p_wc",
        "wecom",
        json!({
            "enabled": true,
            "corp_id": corp_id,
            "token": token,
            "encoding_aes_key": encoding_aes_key
        }),
    );
    let corp_adapter = WeComAdapter::from_config(&corp_cfg).unwrap();

    // URL verification echostr
    let mut q = HashMap::new();
    q.insert("timestamp".into(), "1700".into());
    q.insert("nonce".into(), "n1".into());
    q.insert("echostr".into(), enc_echo.clone());
    q.insert(
        "msg_signature".into(),
        compute_sha1("1700", "n1", &enc_echo),
    );
    match corp_adapter
        .handle_webhook(&HashMap::new(), &q, b"")
        .await
        .unwrap()
    {
        WebhookOutcome::Challenge(v) => assert_eq!(v["echostr"], "echo_verify_99"),
        other => panic!("expected echostr challenge, got {other:?}"),
    }

    // Encrypted XML message
    let inner_xml = "<xml><FromUserName><![CDATA[zhangsan]]></FromUserName><MsgType><![CDATA[text]]></MsgType><Content><![CDATA[企业微信物理题]]></Content><MsgId>1001</MsgId></xml>";
    let enc_xml = wecom_encrypt(&encoding_aes_key, corp_id, inner_xml).unwrap();
    let outer_xml = format!("<xml><Encrypt><![CDATA[{enc_xml}]]></Encrypt></xml>");
    let mut q2 = HashMap::new();
    q2.insert("timestamp".into(), "1701".into());
    q2.insert("nonce".into(), "n2".into());
    q2.insert("msg_signature".into(), compute_sha1("1701", "n2", &enc_xml));
    match corp_adapter
        .handle_webhook(&HashMap::new(), &q2, outer_xml.as_bytes())
        .await
        .unwrap()
    {
        WebhookOutcome::Message(m) => {
            assert_eq!(m.sender_id, "zhangsan");
            assert_eq!(m.text(), "企业微信物理题");
        }
        other => panic!("expected decrypted message, got {other:?}"),
    }

    // B. AI Bot WebSocket long connection + subscribe + enter_chat welcome + streaming reply
    #[derive(Clone, Default)]
    struct WcWsMock {
        received_frames: Arc<AsyncMutex<Vec<Value>>>,
    }
    let st = WcWsMock::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let app = Router::new()
        .route(
            "/aibot",
            get(|ws: WebSocketUpgrade, State(m): State<WcWsMock>| async move {
                ws.on_upgrade(move |mut socket: WebSocket| async move {
                    // 1. Expect aibot_subscribe
                    if let Some(Ok(AxumWsMsg::Text(t))) = socket.recv().await
                        && let Ok(sub) = serde_json::from_str::<Value>(&t)
                    {
                        m.received_frames.lock().await.push(sub.clone());
                        let req_id = sub.pointer("/headers/req_id").and_then(Value::as_str).unwrap_or("");
                        let ok_ack = json!({
                            "headers": { "req_id": req_id },
                            "errcode": 0,
                            "errmsg": "ok"
                        });
                        let _ = socket.send(AxumWsMsg::Text(ok_ack.to_string().into())).await;

                        // 2. Push enter_chat event
                        let enter = json!({
                            "cmd": "aibot_event_callback",
                            "headers": { "req_id": "ev_req_1" },
                            "body": { "chatid": "u_wc_1", "event": { "eventtype": "enter_chat" } }
                        });
                        let _ = socket.send(AxumWsMsg::Text(enter.to_string().into())).await;

                        // 3. Push text message callback
                        let msg_cb = json!({
                            "cmd": "aibot_msg_callback",
                            "headers": { "req_id": "msg_req_1" },
                            "body": {
                                "msgid": "wc_m_1",
                                "chattype": "single",
                                "chatid": "u_wc_1",
                                "from": { "userid": "u_wc_1" },
                                "msgtype": "text",
                                "text": { "content": "解释牛顿第二定律" }
                            }
                        });
                        let _ = socket.send(AxumWsMsg::Text(msg_cb.to_string().into())).await;
                    }

                    while let Some(Ok(AxumWsMsg::Text(t))) = socket.recv().await {
                        if let Ok(v) = serde_json::from_str::<Value>(&t) {
                            m.received_frames.lock().await.push(v);
                        }
                    }
                })
            }),
        )
        .with_state(st.clone());

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let supervisor = ChannelSupervisor::with_defaults();
    let ws_cfg = ChannelAccountConfig::from_partner_channel(
        "p_wc_ws",
        "wecom",
        json!({
            "enabled": true,
            "bot_id": "aib_1",
            "secret": "aib_sec",
            "welcome_message": "欢迎使用 DeepTutor AI 导师！",
            "ws_url": format!("ws://{addr}/aibot")
        }),
    );
    supervisor.start_partner("p_wc_ws".into(), vec![ws_cfg], Arc::new(SimpleEchoOrch));

    for _ in 0..60 {
        let frames = st.received_frames.lock().await;
        if frames.iter().any(|f| f["cmd"] == "aibot_respond_msg")
            && frames
                .iter()
                .any(|f| f["cmd"] == "aibot_respond_welcome_msg")
        {
            break;
        }
        drop(frames);
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let frames = st.received_frames.lock().await;
    assert!(frames.iter().any(|f| f["cmd"] == "aibot_subscribe"));
    assert!(
        frames
            .iter()
            .any(|f| f["cmd"] == "aibot_respond_welcome_msg")
    );
    let reply = frames
        .iter()
        .find(|f| f["cmd"] == "aibot_respond_msg")
        .expect("aibot_respond_msg received");
    assert_eq!(reply["headers"]["req_id"], "msg_req_1");
    assert_eq!(reply["body"]["msgtype"], "stream");
    assert_eq!(reply["body"]["stream"]["finish"], true);
    assert!(
        reply["body"]["stream"]["content"]
            .as_str()
            .unwrap()
            .contains("Tutor[wecom]: 解释牛顿第二定律")
    );
    supervisor.stop_partner("p_wc_ws");
}

// ── 4. Weixin iLink QR + Long-Poll E2E ───────────────────────────────────

#[tokio::test]
async fn weixin_ilink_qr_redirect_and_long_poll_sendmessage_e2e() {
    #[derive(Clone, Default)]
    struct WxMock {
        qr_polls: Arc<AtomicUsize>,
        update_polls: Arc<AtomicUsize>,
        sent_msgs: Arc<AsyncMutex<Vec<Value>>>,
    }
    let st = WxMock::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let base_cl = base.clone();

    let app = Router::new()
        .route(
            "/ilink/bot/get_bot_qrcode",
            get(|| async {
                axum::Json(json!({
                    "qrcode": "qr_id_88",
                    "qrcode_img_content": "https://weixin.qq.com/x/qr_id_88"
                }))
            }),
        )
        .route(
            "/ilink/bot/get_qrcode_status",
            get(move |State(m): State<WxMock>| {
                let b = base_cl.clone();
                async move {
                    let n = m.qr_polls.fetch_add(1, Ordering::SeqCst);
                    match n {
                        0 => axum::Json(json!({ "status": "wait" })),
                        1 => axum::Json(json!({
                            "status": "scaned_but_redirect",
                            "redirect_host": b
                        })),
                        _ => axum::Json(json!({
                            "status": "confirmed",
                            "bot_token": "ilink_live_tok_9",
                            "baseurl": b,
                            "ilink_bot_id": "bot_wx_1",
                            "ilink_user_id": "user_wx_1"
                        })),
                    }
                }
            }),
        )
        .route(
            "/ilink/bot/getupdates",
            post(|State(m): State<WxMock>, headers: HeaderMap, axum::Json(_body): axum::Json<Value>| async move {
                assert!(headers.get("x-wechat-uin").is_some());
                assert_eq!(
                    headers.get("authorization").and_then(|v| v.to_str().ok()),
                    Some("Bearer ilink_live_tok_9")
                );
                let n = m.update_polls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    axum::Json(json!({
                        "ret": 0,
                        "errcode": 0,
                        "get_updates_buf": "cursor_2",
                        "msgs": [{
                            "message_id": "wx_m_1",
                            "message_type": 1,
                            "from_user_id": "wx_student_1",
                            "context_token": "ctx_tok_777",
                            "item_list": [{
                                "type": 1,
                                "text_item": { "text": "这道微积分怎么解？" },
                                "ref_msg": {
                                    "title": "高数例题",
                                    "message_item": { "type": 1, "text_item": { "text": "求 sin(x)/x 极限" } }
                                }
                            }]
                        }]
                    }))
                } else {
                    axum::Json(json!({ "ret": 0, "errcode": 0, "get_updates_buf": "cursor_2", "msgs": [] }))
                }
            }),
        )
        .route(
            "/ilink/bot/sendmessage",
            post(|State(m): State<WxMock>, axum::Json(v): axum::Json<Value>| async move {
                m.sent_msgs.lock().await.push(v);
                axum::Json(json!({ "ret": 0, "errcode": 0 }))
            }),
        )
        .with_state(st.clone());

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    // 1. Exercise full QR login state machine (fetch -> wait -> scanned+redirect -> confirmed).
    let qr_client = WeixinQrClient::new().unwrap();
    let qr = qr_client.fetch_qr_code(&base, "").await.unwrap();
    assert_eq!(qr.qrcode_id, "qr_id_88");
    assert_eq!(qr.scan_payload, "https://weixin.qq.com/x/qr_id_88");

    assert_eq!(
        qr_client
            .poll_qr_code(&base, &qr.qrcode_id, "")
            .await
            .unwrap(),
        WeixinQrOutcome::Waiting
    );
    let next_host = match qr_client
        .poll_qr_code(&base, &qr.qrcode_id, "")
        .await
        .unwrap()
    {
        WeixinQrOutcome::Scanned { poll_base_url } => poll_base_url,
        other => panic!("expected Scanned redirect, got {other:?}"),
    };
    let (token, final_base) = match qr_client
        .poll_qr_code(&next_host, &qr.qrcode_id, "")
        .await
        .unwrap()
    {
        WeixinQrOutcome::Confirmed {
            token, base_url, ..
        } => (token, base_url),
        other => panic!("expected Confirmed, got {other:?}"),
    };
    assert_eq!(token, "ilink_live_tok_9");

    // 2. Run WeixinAdapter through ChannelSupervisor with the confirmed token.
    let supervisor = ChannelSupervisor::with_defaults();
    let cfg = ChannelAccountConfig::from_partner_channel(
        "p_wx",
        "weixin",
        json!({
            "enabled": true,
            "bot_token": token,
            "base_url": final_base,
            "poll_timeout": 5,
            "poll_interval_ms": 30
        }),
    );
    supervisor.start_partner("p_wx".into(), vec![cfg], Arc::new(SimpleEchoOrch));

    for _ in 0..60 {
        if !st.sent_msgs.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let sent = st.sent_msgs.lock().await;
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["msg"]["to_user_id"], "wx_student_1");
    assert_eq!(sent[0]["msg"]["context_token"], "ctx_tok_777");
    let reply_text = sent[0]["msg"]["item_list"][0]["text_item"]["text"]
        .as_str()
        .unwrap();
    assert!(reply_text.contains("[引用: 高数例题 | 求 sin(x)/x 极限]"));
    assert!(reply_text.contains("这道微积分怎么解？"));
    supervisor.stop_partner("p_wx");
}

// ── 5. QQ OpenAPI v2 Gateway WS E2E ──────────────────────────────────────

#[tokio::test]
async fn qq_openapi_v2_gateway_ws_identify_dispatch_and_passive_reply_e2e() {
    #[derive(Clone, Default)]
    struct QqMock {
        identified: Arc<AsyncMutex<Option<Value>>>,
        group_sent: Arc<AsyncMutex<Vec<(String, Value)>>>,
        c2c_sent: Arc<AsyncMutex<Vec<(String, Value)>>>,
    }
    let st = QqMock::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let ws_url = format!("ws://{addr}/qqws");
    let ws_url_cl = ws_url.clone();

    let app = Router::new()
        .route(
            "/app/getAppAccessToken",
            post(|| async {
                axum::Json(json!({ "access_token": "qq_live_tok", "expires_in": "7200" }))
            }),
        )
        .route(
            "/gateway",
            get(move || {
                let u = ws_url_cl.clone();
                async move { axum::Json(json!({ "url": u })) }
            }),
        )
        .route(
            "/v2/groups/{gid}/messages",
            post(
                |State(m): State<QqMock>,
                 Path(gid): Path<String>,
                 headers: HeaderMap,
                 axum::Json(v): axum::Json<Value>| async move {
                    assert_eq!(
                        headers.get("authorization").and_then(|h| h.to_str().ok()),
                        Some("QQBot qq_live_tok")
                    );
                    m.group_sent.lock().await.push((gid, v));
                    axum::Json(json!({ "id": "qq_grp_reply_1" }))
                },
            ),
        )
        .route(
            "/v2/users/{uid}/messages",
            post(
                |State(m): State<QqMock>,
                 Path(uid): Path<String>,
                 axum::Json(v): axum::Json<Value>| async move {
                    m.c2c_sent.lock().await.push((uid, v));
                    axum::Json(json!({ "id": "qq_c2c_reply_1" }))
                },
            ),
        )
        .route(
            "/qqws",
            get(|ws: WebSocketUpgrade, State(m): State<QqMock>| async move {
                ws.on_upgrade(move |mut socket: WebSocket| async move {
                    // 1. OP 10 Hello
                    let hello = json!({ "op": 10, "d": { "heartbeat_interval": 30000 } });
                    let _ = socket.send(AxumWsMsg::Text(hello.to_string().into())).await;

                    // 2. Expect OP 2 Identify
                    if let Some(Ok(AxumWsMsg::Text(t))) = socket.recv().await
                        && let Ok(id_frame) = serde_json::from_str::<Value>(&t)
                    {
                        *m.identified.lock().await = Some(id_frame);

                        // 3. Send OP 0 READY
                        let ready = json!({
                            "op": 0,
                            "s": 1,
                            "t": "READY",
                            "d": { "session_id": "sess_qq_1", "user": { "id": "bot1" } }
                        });
                        let _ = socket.send(AxumWsMsg::Text(ready.to_string().into())).await;

                        // 4. Dispatch GROUP_AT_MESSAGE_CREATE + C2C_MESSAGE_CREATE
                        let grp = json!({
                            "op": 0,
                            "s": 2,
                            "t": "GROUP_AT_MESSAGE_CREATE",
                            "d": {
                                "id": "qq_in_grp_1",
                                "group_openid": "grp_open_7",
                                "author": { "member_openid": "mem_1" },
                                "content": "群里问一下勾股定理"
                            }
                        });
                        let _ = socket.send(AxumWsMsg::Text(grp.to_string().into())).await;

                        let c2c = json!({
                            "op": 0,
                            "s": 3,
                            "t": "C2C_MESSAGE_CREATE",
                            "d": {
                                "id": "qq_in_c2c_1",
                                "author": { "user_openid": "usr_open_9" },
                                "content": "私聊问一下欧拉公式"
                            }
                        });
                        let _ = socket.send(AxumWsMsg::Text(c2c.to_string().into())).await;
                    }

                    tokio::time::sleep(Duration::from_secs(5)).await;
                })
            }),
        )
        .with_state(st.clone());

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let supervisor = ChannelSupervisor::with_defaults();
    let supported = supervisor.registry().supported_types();
    for ch in ["feishu", "dingtalk", "wecom", "weixin", "qq"] {
        assert!(supported.contains(&ch), "missing domestic adapter `{ch}`");
    }

    let cfg = ChannelAccountConfig::from_partner_channel(
        "p_qq",
        "qq",
        json!({
            "enabled": true,
            "app_id": "102030",
            "secret": "qq_sec",
            "auth_base": base,
            "api_base": base
        }),
    );
    supervisor.start_partner("p_qq".into(), vec![cfg], Arc::new(SimpleEchoOrch));

    for _ in 0..60 {
        if !st.group_sent.lock().await.is_empty() && !st.c2c_sent.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let id_frame = st
        .identified
        .lock()
        .await
        .clone()
        .expect("OP 2 Identify sent");
    assert_eq!(id_frame["op"], 2);
    assert_eq!(id_frame["d"]["token"], "QQBot qq_live_tok");
    assert_eq!(id_frame["d"]["intents"], QQ_DEFAULT_INTENTS);

    let g = st.group_sent.lock().await;
    assert_eq!(g.len(), 1);
    assert_eq!(g[0].0, "grp_open_7");
    assert_eq!(g[0].1["msg_id"], "qq_in_grp_1");
    assert!(
        g[0].1["content"]
            .as_str()
            .unwrap()
            .contains("群里问一下勾股定理")
    );

    let c = st.c2c_sent.lock().await;
    assert_eq!(c.len(), 1);
    assert_eq!(c[0].0, "usr_open_9");
    assert_eq!(c[0].1["msg_id"], "qq_in_c2c_1");
    assert!(
        c[0].1["content"]
            .as_str()
            .unwrap()
            .contains("私聊问一下欧拉公式")
    );

    let snap = supervisor.status_snapshot("p_qq").unwrap();
    assert_eq!(snap.channels["qq"].state, ChannelConnectionState::Connected);
    assert_eq!(snap.messages_processed, 2);
    supervisor.stop_partner("p_qq");
}
