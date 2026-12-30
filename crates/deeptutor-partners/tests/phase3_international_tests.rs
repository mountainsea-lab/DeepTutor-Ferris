//! Phase 3 International & Community IM End-to-End Tests:
//! 1. Full 17-adapter ChannelRegistry catalog check
//! 2. Discord (Gateway v10 OP 10/2/0 + REST reply + PATCH streaming edit)
//! 3. Slack (Socket Mode apps.connections.open + envelope ACK + thread_ts + chat.update)
//! 4. Mattermost (API v4 WS authentication_challenge + posted + REST post & patch)
//! 5. Zulip (Event Queue register + BAD_EVENT_QUEUE_ID recovery + stream/private + PATCH edit)
//! 6. NapCat (OneBot v11 WS Bearer auth + get_login_info + array segments + group/private send)
//! 7. MS Teams (Bot Framework Activity webhook + OAuth2 + /v3/conversations reply) & WhatsApp Bridge WS
//! 8. Email (Pure-Rust TCP IMAP4rev1 polling + SMTP AUTH LOGIN threaded reply)

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::ws::{Message as AxumWsMsg, WebSocket, WebSocketUpgrade};
use axum::extract::{Form, Path, State};
use axum::http::HeaderMap;
use axum::routing::{get, patch, post, put};
use deeptutor_partners::PartnerError;
use deeptutor_partners::adapter::{BoxFuture, ChannelAdapter, WebhookOutcome};
use deeptutor_partners::adapters::discord::DISCORD_DEFAULT_INTENTS;
use deeptutor_partners::adapters::msteams::MsTeamsAdapter;
use deeptutor_partners::protocol::{
    ChannelAccountConfig, ChannelConnectionState, InboundMessage, MessageReceipt, OutboundMessage,
    now_unix_secs,
};
use deeptutor_partners::registry::ChannelRegistry;
use deeptutor_partners::router::OrchestratorCallback;
use deeptutor_partners::runtime::ChannelSupervisor;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::sync::Mutex as AsyncMutex;

struct Phase3EchoOrch;

impl OrchestratorCallback for Phase3EchoOrch {
    fn handle_inbound(&self, msg: InboundMessage) -> BoxFuture<'_, Result<String, PartnerError>> {
        Box::pin(async move { Ok(format!("Tutor[{}]: {}", msg.channel_id, msg.text())) })
    }
}

#[test]
fn registry_exposes_all_18_built_in_adapters() {
    let reg = ChannelRegistry::with_defaults();
    let types = reg.supported_types();
    assert_eq!(types.len(), 18, "expected 18 built-in adapters: {types:?}");
    for expected in [
        "agent_wechat",
        "dingtalk",
        "discord",
        "email",
        "feishu",
        "matrix",
        "mattermost",
        "mock",
        "msteams",
        "napcat",
        "qq",
        "slack",
        "telegram",
        "webhook",
        "wecom",
        "weixin",
        "whatsapp",
        "zulip",
    ] {
        assert!(reg.has(expected), "missing adapter `{expected}`");
    }
}

#[tokio::test]
async fn discord_gateway_v10_identify_dispatch_reply_and_patch_edit_e2e() {
    #[derive(Clone, Default)]
    struct DiscordMock {
        identify: Arc<AsyncMutex<Option<Value>>>,
        sent: Arc<AsyncMutex<Vec<Value>>>,
        patched: Arc<AsyncMutex<Vec<Value>>>,
    }
    let st = DiscordMock::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let app = Router::new()
        .route(
            "/channels/{cid}/messages",
            post(
                |State(m): State<DiscordMock>, axum::Json(v): axum::Json<Value>| async move {
                    m.sent.lock().await.push(v);
                    axum::Json(json!({ "id": "disc_out_1" }))
                },
            ),
        )
        .route(
            "/channels/{cid}/messages/{mid}",
            patch(
                |State(m): State<DiscordMock>, axum::Json(v): axum::Json<Value>| async move {
                    m.patched.lock().await.push(v);
                    axum::Json(json!({ "id": "disc_out_1" }))
                },
            ),
        )
        .route(
            "/gw",
            get(|ws: WebSocketUpgrade, State(m): State<DiscordMock>| async move {
                ws.on_upgrade(move |mut socket: WebSocket| async move {
                    let _ = socket
                        .send(AxumWsMsg::Text(
                            json!({ "op": 10, "d": { "heartbeat_interval": 30000 } })
                                .to_string()
                                .into(),
                        ))
                        .await;
                    if let Some(Ok(AxumWsMsg::Text(t))) = socket.recv().await
                        && let Ok(v) = serde_json::from_str::<Value>(&t)
                    {
                        *m.identify.lock().await = Some(v);
                        let _ = socket
                            .send(AxumWsMsg::Text(
                                json!({ "op": 0, "s": 1, "t": "READY", "d": { "user": { "id": "bot_99" } } })
                                    .to_string()
                                    .into(),
                            ))
                            .await;
                        let _ = socket
                            .send(AxumWsMsg::Text(
                                json!({
                                    "op": 0,
                                    "s": 2,
                                    "t": "MESSAGE_CREATE",
                                    "d": {
                                        "id": "disc_in_1",
                                        "channel_id": "ch_math",
                                        "guild_id": "g_1",
                                        "author": { "id": "stu_1", "username": "alice", "bot": false },
                                        "content": "<@bot_99> Explain eigenvalues"
                                    }
                                })
                                .to_string()
                                .into(),
                            ))
                            .await;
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
    let cfg = ChannelAccountConfig::from_partner_channel(
        "p_disc",
        "discord",
        json!({
            "enabled": true,
            "token": "disc_tok_1",
            "api_base": format!("http://{addr}"),
            "gateway_url": format!("ws://{addr}/gw"),
            "group_policy": "mention"
        }),
    );
    supervisor.start_partner("p_disc".into(), vec![cfg], Arc::new(Phase3EchoOrch));

    for _ in 0..60 {
        if !st.sent.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let id_frame = st.identify.lock().await.clone().expect("Identify received");
    assert_eq!(id_frame["op"], 2);
    assert_eq!(id_frame["d"]["intents"], DISCORD_DEFAULT_INTENTS);

    let sent = st.sent.lock().await;
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["content"], "Tutor[discord]: Explain eigenvalues");
    assert_eq!(sent[0]["message_reference"]["message_id"], "disc_in_1");

    let adapter = supervisor.get_adapter("p_disc", "discord").unwrap();
    adapter
        .edit_message(
            &MessageReceipt {
                channel_id: "discord".into(),
                conversation_id: "ch_math".into(),
                message_id: "disc_out_1".into(),
                sent_at: now_unix_secs(),
            },
            "Streamed Discord edit",
        )
        .await
        .unwrap();
    assert_eq!(
        st.patched.lock().await[0]["content"],
        "Streamed Discord edit"
    );
    supervisor.stop_partner("p_disc");
}

#[tokio::test]
async fn slack_socket_mode_ack_thread_reply_and_chat_update_e2e() {
    #[derive(Clone, Default)]
    struct SlackMock {
        acks: Arc<AsyncMutex<Vec<Value>>>,
        posted: Arc<AsyncMutex<Vec<Value>>>,
        updated: Arc<AsyncMutex<Vec<Value>>>,
    }
    let st = SlackMock::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let ws_url = format!("ws://{addr}/socket");
    let ws_url_cl = ws_url.clone();

    let app = Router::new()
        .route(
            "/auth.test",
            post(|| async { axum::Json(json!({ "ok": true, "user_id": "U_BOT" })) }),
        )
        .route(
            "/apps.connections.open",
            post(move || {
                let u = ws_url_cl.clone();
                async move { axum::Json(json!({ "ok": true, "url": u })) }
            }),
        )
        .route(
            "/chat.postMessage",
            post(
                |State(m): State<SlackMock>, axum::Json(v): axum::Json<Value>| async move {
                    m.posted.lock().await.push(v);
                    axum::Json(json!({ "ok": true, "ts": "1700.0002" }))
                },
            ),
        )
        .route(
            "/chat.update",
            post(
                |State(m): State<SlackMock>, axum::Json(v): axum::Json<Value>| async move {
                    m.updated.lock().await.push(v);
                    axum::Json(json!({ "ok": true, "ts": "1700.0002" }))
                },
            ),
        )
        .route(
            "/socket",
            get(
                |ws: WebSocketUpgrade, State(m): State<SlackMock>| async move {
                    ws.on_upgrade(move |mut socket: WebSocket| async move {
                        let _ = socket
                            .send(AxumWsMsg::Text(
                                json!({ "type": "hello" }).to_string().into(),
                            ))
                            .await;
                        let ev = json!({
                            "type": "events_api",
                            "envelope_id": "env_sl_1",
                            "payload": {
                                "event": {
                                    "type": "app_mention",
                                    "user": "U_ALICE",
                                    "channel": "C_STUDY",
                                    "channel_type": "channel",
                                    "ts": "1700.0001",
                                    "text": "<@U_BOT> Summarize Bayes rule"
                                }
                            }
                        });
                        let _ = socket.send(AxumWsMsg::Text(ev.to_string().into())).await;
                        while let Some(Ok(AxumWsMsg::Text(t))) = socket.recv().await {
                            if let Ok(v) = serde_json::from_str::<Value>(&t) {
                                m.acks.lock().await.push(v);
                                break;
                            }
                        }
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    })
                },
            ),
        )
        .with_state(st.clone());

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let supervisor = ChannelSupervisor::with_defaults();
    let cfg = ChannelAccountConfig::from_partner_channel(
        "p_sl",
        "slack",
        json!({
            "enabled": true,
            "bot_token": "xoxb-1",
            "app_token": "xapp-1",
            "api_base": format!("http://{addr}"),
            "group_policy": "mention"
        }),
    );
    supervisor.start_partner("p_sl".into(), vec![cfg], Arc::new(Phase3EchoOrch));

    for _ in 0..60 {
        if !st.posted.lock().await.is_empty() && !st.acks.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    assert_eq!(st.acks.lock().await[0]["envelope_id"], "env_sl_1");
    let posted = st.posted.lock().await;
    assert_eq!(posted[0]["channel"], "C_STUDY");
    assert_eq!(posted[0]["thread_ts"], "1700.0001");
    assert_eq!(posted[0]["text"], "Tutor[slack]: Summarize Bayes rule");

    let adapter = supervisor.get_adapter("p_sl", "slack").unwrap();
    adapter
        .edit_message(
            &MessageReceipt {
                channel_id: "slack".into(),
                conversation_id: "C_STUDY".into(),
                message_id: "1700.0002".into(),
                sent_at: now_unix_secs(),
            },
            "Updated Slack stream",
        )
        .await
        .unwrap();
    assert_eq!(st.updated.lock().await[0]["text"], "Updated Slack stream");
    supervisor.stop_partner("p_sl");
}

#[tokio::test]
async fn mattermost_ws_auth_posted_and_rest_patch_e2e() {
    #[derive(Clone, Default)]
    struct MmMock {
        authed: Arc<AsyncMutex<Option<Value>>>,
        posts: Arc<AsyncMutex<Vec<Value>>>,
        patched: Arc<AsyncMutex<Vec<Value>>>,
    }
    let st = MmMock::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let app = Router::new()
        .route(
            "/api/v4/users/me",
            get(|| async { axum::Json(json!({ "id": "mm_bot", "username": "deeptutor" })) }),
        )
        .route(
            "/api/v4/posts",
            post(
                |State(m): State<MmMock>, axum::Json(v): axum::Json<Value>| async move {
                    m.posts.lock().await.push(v);
                    axum::Json(json!({ "id": "mm_p_out_1" }))
                },
            ),
        )
        .route(
            "/api/v4/posts/{pid}/patch",
            put(
                |State(m): State<MmMock>, axum::Json(v): axum::Json<Value>| async move {
                    m.patched.lock().await.push(v);
                    axum::Json(json!({ "id": "mm_p_out_1" }))
                },
            ),
        )
        .route(
            "/api/v4/websocket",
            get(|ws: WebSocketUpgrade, State(m): State<MmMock>| async move {
                ws.on_upgrade(move |mut socket: WebSocket| async move {
                    if let Some(Ok(AxumWsMsg::Text(t))) = socket.recv().await
                        && let Ok(auth) = serde_json::from_str::<Value>(&t)
                    {
                        *m.authed.lock().await = Some(auth);
                        let post_json = json!({
                            "id": "mm_in_1",
                            "channel_id": "ch_mm_1",
                            "user_id": "u_bob",
                            "type": "",
                            "message": "@deeptutor Prove Cauchy-Schwarz"
                        })
                        .to_string();
                        let ev = json!({
                            "event": "posted",
                            "data": { "channel_type": "O", "post": post_json }
                        });
                        let _ = socket.send(AxumWsMsg::Text(ev.to_string().into())).await;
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
    let cfg = ChannelAccountConfig::from_partner_channel(
        "p_mm",
        "mattermost",
        json!({
            "enabled": true,
            "server_url": format!("http://{addr}"),
            "bot_token": "mm_tok_1",
            "group_policy": "mention"
        }),
    );
    supervisor.start_partner("p_mm".into(), vec![cfg], Arc::new(Phase3EchoOrch));

    for _ in 0..60 {
        if !st.posts.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    assert_eq!(
        st.authed.lock().await.as_ref().unwrap()["action"],
        "authentication_challenge"
    );
    let posts = st.posts.lock().await;
    assert_eq!(posts[0]["channel_id"], "ch_mm_1");
    assert_eq!(posts[0]["root_id"], "mm_in_1");
    assert_eq!(
        posts[0]["message"],
        "Tutor[mattermost]: Prove Cauchy-Schwarz"
    );

    let adapter = supervisor.get_adapter("p_mm", "mattermost").unwrap();
    adapter
        .edit_message(
            &MessageReceipt {
                channel_id: "mattermost".into(),
                conversation_id: "ch_mm_1".into(),
                message_id: "mm_p_out_1".into(),
                sent_at: now_unix_secs(),
            },
            "Patched MM post",
        )
        .await
        .unwrap();
    assert_eq!(st.patched.lock().await[0]["message"], "Patched MM post");
    supervisor.stop_partner("p_mm");
}

#[tokio::test]
async fn zulip_event_queue_register_poll_stream_and_private_e2e() {
    #[derive(Clone, Default)]
    struct ZulipMock {
        reg_calls: Arc<AtomicUsize>,
        ev_calls: Arc<AtomicUsize>,
        sent: Arc<AsyncMutex<Vec<HashMap<String, String>>>>,
        edited: Arc<AsyncMutex<Vec<HashMap<String, String>>>>,
    }
    let st = ZulipMock::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let app = Router::new()
        .route(
            "/api/v1/users/me",
            get(|| async {
                axum::Json(json!({ "result": "success", "user_id": 100, "email": "bot@z.org" }))
            }),
        )
        .route(
            "/api/v1/register",
            post(|State(m): State<ZulipMock>| async move {
                let n = m.reg_calls.fetch_add(1, Ordering::SeqCst);
                axum::Json(json!({
                    "result": "success",
                    "queue_id": format!("q_{n}"),
                    "last_event_id": -1
                }))
            }),
        )
        .route(
            "/api/v1/events",
            get(|State(m): State<ZulipMock>| async move {
                let n = m.ev_calls.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    // Simulate expired queue to verify automatic re-registration.
                    axum::Json(json!({ "result": "error", "code": "BAD_EVENT_QUEUE_ID" }))
                } else if n == 1 {
                    axum::Json(json!({
                        "result": "success",
                        "events": [
                            {
                                "id": 1,
                                "type": "message",
                                "flags": ["mentioned"],
                                "message": {
                                    "id": 501,
                                    "type": "stream",
                                    "sender_id": 200,
                                    "sender_email": "alice@z.org",
                                    "display_recipient": "calculus",
                                    "subject": "limits",
                                    "content": "Explain L'Hopital"
                                }
                            },
                            {
                                "id": 2,
                                "type": "message",
                                "message": {
                                    "id": 502,
                                    "type": "private",
                                    "sender_id": 201,
                                    "sender_email": "bob@z.org",
                                    "content": "Private quiz me"
                                }
                            }
                        ]
                    }))
                } else {
                    axum::Json(json!({ "result": "success", "events": [] }))
                }
            }),
        )
        .route(
            "/api/v1/messages",
            post(
                |State(m): State<ZulipMock>, Form(form): Form<HashMap<String, String>>| async move {
                    m.sent.lock().await.push(form);
                    axum::Json(json!({ "result": "success", "id": 901 }))
                },
            ),
        )
        .route(
            "/api/v1/messages/{mid}",
            patch(
                |State(m): State<ZulipMock>, Form(form): Form<HashMap<String, String>>| async move {
                    m.edited.lock().await.push(form);
                    axum::Json(json!({ "result": "success" }))
                },
            ),
        )
        .with_state(st.clone());

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let supervisor = ChannelSupervisor::with_defaults();
    let cfg = ChannelAccountConfig::from_partner_channel(
        "p_z",
        "zulip",
        json!({
            "enabled": true,
            "site": format!("http://{addr}"),
            "email": "bot@z.org",
            "api_key": "z_key_1",
            "group_policy": "mention",
            "poll_interval_ms": 20
        }),
    );
    supervisor.start_partner("p_z".into(), vec![cfg], Arc::new(Phase3EchoOrch));

    for _ in 0..60 {
        if st.sent.lock().await.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    assert!(st.reg_calls.load(Ordering::SeqCst) >= 2);
    let sent = st.sent.lock().await;
    assert_eq!(sent.len(), 2);
    assert_eq!(sent[0].get("type").map(String::as_str), Some("stream"));
    assert_eq!(sent[0].get("to").map(String::as_str), Some("calculus"));
    assert_eq!(sent[0].get("topic").map(String::as_str), Some("limits"));
    assert_eq!(sent[1].get("type").map(String::as_str), Some("private"));
    assert_eq!(sent[1].get("to").map(String::as_str), Some("[201]"));

    let adapter = supervisor.get_adapter("p_z", "zulip").unwrap();
    adapter
        .edit_message(
            &MessageReceipt {
                channel_id: "zulip".into(),
                conversation_id: "pm:201".into(),
                message_id: "901".into(),
                sent_at: now_unix_secs(),
            },
            "Edited Zulip msg",
        )
        .await
        .unwrap();
    assert_eq!(
        st.edited.lock().await[0].get("content").map(String::as_str),
        Some("Edited Zulip msg")
    );
    supervisor.stop_partner("p_z");
}

#[tokio::test]
async fn napcat_onebot_v11_ws_segments_and_group_private_send_e2e() {
    #[derive(Clone, Default)]
    struct NapMock {
        auth_ok: Arc<AsyncMutex<bool>>,
        actions: Arc<AsyncMutex<Vec<Value>>>,
    }
    let st = NapMock::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let app = Router::new()
        .route(
            "/onebot",
            get(
                |headers: HeaderMap, ws: WebSocketUpgrade, State(m): State<NapMock>| async move {
                    let auth_match = headers.get("authorization").and_then(|v| v.to_str().ok())
                        == Some("Bearer nap_secret_1");
                    *m.auth_ok.lock().await = auth_match;
                    ws.on_upgrade(move |mut socket: WebSocket| async move {
                        if let Some(Ok(AxumWsMsg::Text(t))) = socket.recv().await
                            && let Ok(req) = serde_json::from_str::<Value>(&t)
                            && req["action"] == "get_login_info"
                        {
                            let echo = req["echo"].as_str().unwrap_or("");
                            let resp = json!({
                                "status": "ok",
                                "retcode": 0,
                                "data": { "user_id": 9999, "nickname": "DeepTutorQQ" },
                                "echo": echo
                            });
                            let _ = socket.send(AxumWsMsg::Text(resp.to_string().into())).await;

                            let grp_msg = json!({
                                "post_type": "message",
                                "message_type": "group",
                                "self_id": 9999,
                                "group_id": 778899,
                                "user_id": 12345,
                                "message_id": 401,
                                "sender": { "nickname": "小李" },
                                "message": [
                                    { "type": "at", "data": { "qq": "9999" } },
                                    { "type": "text", "data": { "text": "帮我讲解二次函数" } }
                                ]
                            });
                            let _ = socket
                                .send(AxumWsMsg::Text(grp_msg.to_string().into()))
                                .await;
                        }
                        while let Some(Ok(AxumWsMsg::Text(t))) = socket.recv().await {
                            if let Ok(v) = serde_json::from_str::<Value>(&t) {
                                m.actions.lock().await.push(v);
                            }
                        }
                    })
                },
            ),
        )
        .with_state(st.clone());

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let supervisor = ChannelSupervisor::with_defaults();
    let cfg = ChannelAccountConfig::from_partner_channel(
        "p_nap",
        "napcat",
        json!({
            "enabled": true,
            "ws_url": format!("ws://{addr}/onebot"),
            "access_token": "nap_secret_1",
            "group_policy": "mention"
        }),
    );
    supervisor.start_partner("p_nap".into(), vec![cfg], Arc::new(Phase3EchoOrch));

    for _ in 0..60 {
        if !st.actions.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    assert!(*st.auth_ok.lock().await);
    let actions = st.actions.lock().await;
    assert_eq!(actions[0]["action"], "send_group_msg");
    assert_eq!(actions[0]["params"]["group_id"], 778899);
    let segs = actions[0]["params"]["message"].as_array().unwrap();
    assert!(segs.iter().any(|s| {
        s["type"] == "text"
            && s["data"]["text"]
                .as_str()
                .unwrap_or("")
                .contains("帮我讲解二次函数")
    }));
    supervisor.stop_partner("p_nap");
}

#[tokio::test]
async fn msteams_webhook_oauth_activity_reply_and_whatsapp_bridge_ws_e2e() {
    // A. MS Teams webhook + OAuth2 + Bot Framework REST activity reply
    #[derive(Clone, Default)]
    struct TeamsMock {
        activities: Arc<AsyncMutex<Vec<Value>>>,
    }
    let mst = TeamsMock::default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");

    let app = Router::new()
        .route(
            "/oauth/token",
            post(|| async {
                axum::Json(json!({ "access_token": "bf_tok_1", "expires_in": 3600 }))
            }),
        )
        .route(
            "/v3/conversations/{cid}/activities",
            post(
                |State(m): State<TeamsMock>,
                 Path(_cid): Path<String>,
                 axum::Json(v): axum::Json<Value>| async move {
                    m.activities.lock().await.push(v);
                    axum::Json(json!({ "id": "act_out_1" }))
                },
            ),
        )
        .with_state(mst.clone());

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let cfg = ChannelAccountConfig::from_partner_channel(
        "p_ms",
        "msteams",
        json!({
            "enabled": true,
            "app_id": "ms_app_1",
            "app_password": "ms_pw_1",
            "token_url": format!("{base}/oauth/token")
        }),
    );
    let teams = MsTeamsAdapter::from_config(&cfg).unwrap();
    let activity = serde_json::to_vec(&json!({
        "type": "message",
        "id": "act_in_1",
        "serviceUrl": base,
        "from": { "id": "u_ms_1", "aadObjectId": "aad_1" },
        "conversation": { "id": "conv_ms_1", "conversationType": "personal" },
        "text": "<at>DeepTutor</at> Explain backpropagation"
    }))
    .unwrap();
    let inbound = match teams
        .handle_webhook(&HashMap::new(), &HashMap::new(), &activity)
        .await
        .unwrap()
    {
        WebhookOutcome::Message(m) => *m,
        other => panic!("expected MS Teams message, got {other:?}"),
    };
    assert_eq!(inbound.text(), "Explain backpropagation");

    let receipt = teams
        .send(OutboundMessage::text(
            "msteams",
            "default",
            &inbound.conversation_id,
            "Backprop uses the chain rule.",
        ))
        .await
        .unwrap();
    assert_eq!(receipt.message_id, "act_out_1");
    assert_eq!(
        mst.activities.lock().await[0]["text"],
        "Backprop uses the chain rule."
    );

    // B. WhatsApp Bridge WS (auth + QR setup_state + inbound message + outbound send)
    #[derive(Clone, Default)]
    struct WaMock {
        sent: Arc<AsyncMutex<Vec<Value>>>,
    }
    let wa_st = WaMock::default();
    let wa_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let wa_addr = wa_listener.local_addr().unwrap();
    let wa_app = Router::new()
        .route(
            "/wa",
            get(|ws: WebSocketUpgrade, State(m): State<WaMock>| async move {
                ws.on_upgrade(move |mut socket: WebSocket| async move {
                    if let Some(Ok(AxumWsMsg::Text(t))) = socket.recv().await
                        && let Ok(v) = serde_json::from_str::<Value>(&t)
                    {
                        m.sent.lock().await.push(v);
                    }
                    let _ = socket
                        .send(AxumWsMsg::Text(
                            json!({ "type": "qr", "qr": "wa_qr_payload_123" })
                                .to_string()
                                .into(),
                        ))
                        .await;
                    let _ = socket
                        .send(AxumWsMsg::Text(
                            json!({
                                "type": "message",
                                "id": "wa_m_1",
                                "sender": "8613800138000@s.whatsapp.net",
                                "content": "Hello from WhatsApp"
                            })
                            .to_string()
                            .into(),
                        ))
                        .await;
                    while let Some(Ok(AxumWsMsg::Text(t))) = socket.recv().await {
                        if let Ok(v) = serde_json::from_str::<Value>(&t) {
                            m.sent.lock().await.push(v);
                        }
                    }
                })
            }),
        )
        .with_state(wa_st.clone());
    tokio::spawn(async move {
        let _ = axum::serve(wa_listener, wa_app).await;
    });

    let supervisor = ChannelSupervisor::with_defaults();
    let wa_cfg = ChannelAccountConfig::from_partner_channel(
        "p_wa",
        "whatsapp",
        json!({
            "enabled": true,
            "bridge_url": format!("ws://{wa_addr}/wa"),
            "bridge_token": "wa_tok_1"
        }),
    );
    supervisor.start_partner("p_wa".into(), vec![wa_cfg], Arc::new(Phase3EchoOrch));

    for _ in 0..60 {
        if wa_st.sent.lock().await.iter().any(|v| v["type"] == "send") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let frames = wa_st.sent.lock().await;
    assert!(
        frames
            .iter()
            .any(|v| v["type"] == "auth" && v["token"] == "wa_tok_1")
    );
    let reply = frames
        .iter()
        .find(|v| v["type"] == "send")
        .expect("WhatsApp send frame");
    assert_eq!(reply["to"], "8613800138000@s.whatsapp.net");
    assert_eq!(reply["text"], "Tutor[whatsapp]: Hello from WhatsApp");
    let snap = supervisor.status_snapshot("p_wa").unwrap();
    assert_eq!(
        snap.channels["whatsapp"]
            .setup_state
            .as_ref()
            .and_then(|s| s.qr_payload.as_deref()),
        Some("wa_qr_payload_123")
    );
    supervisor.stop_partner("p_wa");
}

#[tokio::test]
async fn email_pure_rust_imap_poll_and_smtp_reply_e2e() {
    // 1. Minimal local TCP IMAP4rev1 mock server
    let imap_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let imap_port = imap_listener.local_addr().unwrap().port();
    let imap_served = Arc::new(AtomicUsize::new(0));
    let imap_served_cl = imap_served.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = imap_listener.accept().await {
            let served = imap_served_cl.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                let _ = reader
                    .get_mut()
                    .write_all(b"* OK Mock IMAP ready\r\n")
                    .await;
                let mut line = String::new();
                while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                    let trimmed = line.trim();
                    let mut parts = trimmed.splitn(2, ' ');
                    let tag = parts.next().unwrap_or("A0");
                    let cmd = parts.next().unwrap_or("");
                    if cmd.starts_with("LOGIN")
                        || cmd.starts_with("SELECT")
                        || cmd.starts_with("UID STORE")
                    {
                        let _ = reader
                            .get_mut()
                            .write_all(format!("{tag} OK Done\r\n").as_bytes())
                            .await;
                    } else if cmd.starts_with("UID SEARCH") {
                        if served.fetch_add(1, Ordering::SeqCst) == 0 {
                            let _ = reader.get_mut().write_all(b"* SEARCH 42\r\n").await;
                        } else {
                            let _ = reader.get_mut().write_all(b"* SEARCH\r\n").await;
                        }
                        let _ = reader
                            .get_mut()
                            .write_all(format!("{tag} OK SEARCH completed\r\n").as_bytes())
                            .await;
                    } else if cmd.starts_with("UID FETCH") {
                        let raw_email = "From: Student <student@school.edu>\r\nSubject: Calculus HW\r\nMessage-ID: <hw-42@school.edu>\r\n\r\nWhat is the derivative of ln(x)?";
                        let resp = format!(
                            "* 1 FETCH (UID 42 BODY[] {{{}}}\r\n{raw_email})\r\n{tag} OK FETCH completed\r\n",
                            raw_email.len()
                        );
                        let _ = reader.get_mut().write_all(resp.as_bytes()).await;
                    } else if cmd.starts_with("LOGOUT") {
                        let _ = reader
                            .get_mut()
                            .write_all(format!("* BYE\r\n{tag} OK LOGOUT\r\n").as_bytes())
                            .await;
                        break;
                    }
                    line.clear();
                }
            });
        }
    });

    // 2. Minimal local TCP SMTP mock server
    let smtp_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let smtp_port = smtp_listener.local_addr().unwrap().port();
    let smtp_received: Arc<AsyncMutex<Vec<String>>> = Arc::new(AsyncMutex::new(Vec::new()));
    let smtp_rec_cl = smtp_received.clone();
    tokio::spawn(async move {
        while let Ok((stream, _)) = smtp_listener.accept().await {
            let store = smtp_rec_cl.clone();
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                let _ = reader.get_mut().write_all(b"220 mock.smtp ESMTP\r\n").await;
                let mut line = String::new();
                let mut auth_step = 0u8;
                let mut in_data = false;
                let mut data_buf = String::new();

                while reader.read_line(&mut line).await.unwrap_or(0) > 0 {
                    let trimmed = line.trim_end_matches(['\r', '\n']);
                    if in_data {
                        if trimmed == "." {
                            store.lock().await.push(data_buf.clone());
                            data_buf.clear();
                            in_data = false;
                            let _ = reader.get_mut().write_all(b"250 OK queued\r\n").await;
                        } else {
                            data_buf.push_str(trimmed);
                            data_buf.push('\n');
                        }
                    } else if auth_step == 1 {
                        auth_step = 2;
                        let _ = reader.get_mut().write_all(b"334 UGFzc3dvcmQ6\r\n").await;
                    } else if auth_step == 2 {
                        auth_step = 0;
                        let _ = reader.get_mut().write_all(b"235 Auth OK\r\n").await;
                    } else if trimmed.starts_with("EHLO") {
                        let _ = reader
                            .get_mut()
                            .write_all(b"250-mock.smtp\r\n250 AUTH LOGIN\r\n")
                            .await;
                    } else if trimmed == "AUTH LOGIN" {
                        auth_step = 1;
                        let _ = reader.get_mut().write_all(b"334 VXNlcm5hbWU6\r\n").await;
                    } else if trimmed.starts_with("MAIL FROM") || trimmed.starts_with("RCPT TO") {
                        let _ = reader.get_mut().write_all(b"250 OK\r\n").await;
                    } else if trimmed == "DATA" {
                        in_data = true;
                        let _ = reader
                            .get_mut()
                            .write_all(b"354 Start mail input\r\n")
                            .await;
                    } else if trimmed == "QUIT" {
                        let _ = reader.get_mut().write_all(b"221 Bye\r\n").await;
                        break;
                    }
                    line.clear();
                }
            });
        }
    });

    let supervisor = ChannelSupervisor::with_defaults();
    let cfg = ChannelAccountConfig::from_partner_channel(
        "p_mail",
        "email",
        json!({
            "enabled": true,
            "consent_granted": true,
            "imap_host": "127.0.0.1",
            "imap_port": imap_port,
            "imap_use_ssl": false,
            "imap_user": "tutor@school.edu",
            "imap_password": "secret",
            "smtp_host": "127.0.0.1",
            "smtp_port": smtp_port,
            "smtp_use_tls": false,
            "smtp_use_ssl": false,
            "smtp_user": "tutor@school.edu",
            "smtp_password": "secret",
            "poll_interval_ms": 60
        }),
    );
    supervisor.start_partner("p_mail".into(), vec![cfg], Arc::new(Phase3EchoOrch));

    for _ in 0..60 {
        if !smtp_received.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }

    let mails = smtp_received.lock().await;
    assert_eq!(mails.len(), 1);
    assert!(mails[0].contains("To: student@school.edu"));
    assert!(mails[0].contains("Subject: Re: Calculus HW"));
    assert!(mails[0].contains("In-Reply-To: <hw-42@school.edu>"));
    assert!(mails[0].contains("What is the derivative of ln(x)?"));

    let snap = supervisor.status_snapshot("p_mail").unwrap();
    assert_eq!(
        snap.channels["email"].state,
        ChannelConnectionState::Connected
    );
    assert_eq!(snap.messages_processed, 1);
    supervisor.stop_partner("p_mail");
}
