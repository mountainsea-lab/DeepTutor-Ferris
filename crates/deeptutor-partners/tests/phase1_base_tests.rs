//! Phase 1 Unified Multi-Channel Messaging Base — unit & async E2E verification tests.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::routing::{get, post, put};
use deeptutor_partners::PartnerError;
use deeptutor_partners::adapter::{BoxFuture, ChannelAdapter, WebhookOutcome};
use deeptutor_partners::adapters::mock::{MockAdapter, MockAdapterFactory};
use deeptutor_partners::adapters::webhook::{WebhookAdapter, verify_webhook_hmac_hex};
use deeptutor_partners::bus::{DeduplicationCache, SenderRateLimiter};
use deeptutor_partners::protocol::{
    ChannelAccountConfig, ChannelCapabilities, ChannelConnectionState, InboundMessage,
    MessageContent, OutboundMessage, now_unix_secs, sanitize_metadata,
};
use deeptutor_partners::registry::ChannelRegistry;
use deeptutor_partners::router::{
    BuiltInCommand, OrchestratorCallback, StreamingResponseRouter, is_sender_allowed,
    parse_builtin_command, split_message_safe,
};
use deeptutor_partners::runtime::{ChannelSupervisor, SupervisorTuning};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::{Mutex as AsyncMutex, mpsc};

struct EchoOrchestrator {
    inbound_calls: Arc<AtomicUsize>,
    completed_turns: Arc<AsyncMutex<Vec<(String, String, String)>>>,
}

impl EchoOrchestrator {
    fn new() -> Self {
        Self {
            inbound_calls: Arc::new(AtomicUsize::new(0)),
            completed_turns: Arc::new(AsyncMutex::new(Vec::new())),
        }
    }
}

impl OrchestratorCallback for EchoOrchestrator {
    fn handle_inbound(&self, msg: InboundMessage) -> BoxFuture<'_, Result<String, PartnerError>> {
        Box::pin(async move {
            self.inbound_calls.fetch_add(1, Ordering::SeqCst);
            Ok(format!("Echo[{}]: {}", msg.session_key(), msg.text()))
        })
    }

    fn on_turn_completed(&self, msg: &InboundMessage, reply: &str) -> BoxFuture<'_, ()> {
        let sk = msg.session_key();
        let prompt = msg.text();
        let reply = reply.to_string();
        Box::pin(async move {
            self.completed_turns.lock().await.push((sk, prompt, reply));
        })
    }
}

fn make_msg(
    partner_id: &str,
    channel: &str,
    account: &str,
    sender: &str,
    conv: &str,
    msg_id: &str,
    text: &str,
) -> InboundMessage {
    InboundMessage {
        channel_id: channel.to_string(),
        account_id: account.to_string(),
        partner_id: partner_id.to_string(),
        sender_id: sender.to_string(),
        conversation_id: conv.to_string(),
        thread_id: None,
        message_id: msg_id.to_string(),
        content: MessageContent::text(text),
        timestamp: now_unix_secs(),
        is_group: false,
        metadata: json!({}),
    }
}

#[test]
fn protocol_session_key_dedup_and_metadata_sanitization() {
    let mut m = make_msg("p1", "telegram", "default", "u1", "chat42", "m1", "hi");
    assert_eq!(m.session_key(), "telegram:chat42");
    assert_eq!(m.dedup_key(), "p1|telegram|default|m1");

    m.thread_id = Some("topic9".to_string());
    assert_eq!(m.session_key(), "telegram:chat42:thread:topic9");

    m.account_id = "campus_bot".to_string();
    assert_eq!(m.session_key(), "telegram:campus_bot:chat42:thread:topic9");

    m.thread_id = None;
    assert_eq!(m.session_key(), "telegram:campus_bot:chat42");

    let big = "x".repeat(5000);
    let clean = sanitize_metadata(json!({
        "token": "secret-tok",
        "nested": { "app_secret": "shh", "safe": "ok" },
        "huge": big,
    }));
    assert_eq!(clean["token"], "***");
    assert_eq!(clean["nested"]["app_secret"], "***");
    assert_eq!(clean["nested"]["safe"], "ok");
    assert!(clean["huge"].as_str().unwrap().ends_with("…[truncated]"));
}

#[test]
fn bus_dedup_ttl_capacity_and_rate_limiter() {
    let mut cache = DeduplicationCache::new(16, Duration::from_millis(60));
    assert!(cache.check_and_insert("k1"));
    assert!(!cache.check_and_insert("k1"));
    std::thread::sleep(Duration::from_millis(80));
    assert!(cache.check_and_insert("k1"));

    // Capacity bound test (minimum capacity is 16).
    let mut bounded = DeduplicationCache::new(16, Duration::from_secs(60));
    for i in 0..30 {
        assert!(bounded.check_and_insert(&format!("id_{i}")));
    }
    assert!(bounded.len() <= 16);

    // Rate limiter sliding window test.
    let mut rl = SenderRateLimiter::new(3, Duration::from_millis(70));
    assert!(rl.allow("s1"));
    assert!(rl.allow("s1"));
    assert!(rl.allow("s1"));
    assert!(!rl.allow("s1"));
    assert!(rl.allow("s2")); // independent sender
    std::thread::sleep(Duration::from_millis(85));
    assert!(rl.allow("s1"));
}

#[test]
fn router_commands_allowlist_and_safe_markdown_latex_splitting() {
    assert_eq!(parse_builtin_command("/help"), Some(BuiltInCommand::Help));
    assert_eq!(
        parse_builtin_command("/STATUS@deeptutor_bot extra"),
        Some(BuiltInCommand::Status)
    );
    assert_eq!(
        parse_builtin_command("/new"),
        Some(BuiltInCommand::NewSession)
    );
    assert_eq!(parse_builtin_command("hello /help"), None);

    assert!(is_sender_allowed(&[], "anyone"));
    assert!(is_sender_allowed(&["*".to_string()], "anyone"));
    assert!(is_sender_allowed(&["Alice".to_string()], "alice"));
    assert!(!is_sender_allowed(&["Alice".to_string()], "bob"));

    // 1. Display LaTeX math block must not be torn apart across chunks.
    let math_doc = "导数基本公式如下，请记住这个经典定积分结论：\n\n$$\n\\int_0^1 x^2 \\, dx = \\frac{1}{3}\n$$\n\n接下来我们做一道练习题。";
    let chunks = split_message_safe(math_doc, 48);
    assert!(chunks.len() >= 2);
    let math_chunk = chunks
        .iter()
        .find(|c| c.contains("\\int_0^1"))
        .expect("math chunk exists");
    assert_eq!(
        math_chunk.matches("$$").count(),
        2,
        "display math block must remain balanced inside a single chunk: {math_chunk:?}"
    );

    // 2. Oversized fenced code block must close & reopen fences cleanly.
    let code_doc = "```rust\nfn line_one() { println!(\"1\"); }\nfn line_two() { println!(\"2\"); }\nfn line_three() { println!(\"3\"); }\nfn line_four() { println!(\"4\"); }\n```";
    let code_chunks = split_message_safe(code_doc, 65);
    assert!(code_chunks.len() >= 2);
    for chunk in &code_chunks {
        assert!(
            chunk.chars().count() <= 65,
            "chunk exceeded max_chars ({} > 65): {chunk:?}",
            chunk.chars().count()
        );
        assert_eq!(
            chunk.matches("```").count() % 2,
            0,
            "unbalanced code fence in chunk: {chunk:?}"
        );
    }
    assert!(code_chunks[1].starts_with("```rust\n"));
}

#[tokio::test]
async fn router_streaming_edit_throttling_overflow_and_fallback() {
    // 1. Streaming-capable adapter: initial send + throttled edit_message + final flush.
    let caps = ChannelCapabilities {
        streaming: true,
        edit_message: true,
        stream_edit_interval_ms: 35,
        max_text_len: 200,
        ..Default::default()
    };

    let mock = Arc::new(MockAdapter::with_capabilities("default", caps.clone()));
    let adapter: Arc<dyn ChannelAdapter> = mock.clone();
    let (tx, rx) = mpsc::channel(16);

    let producer = tokio::spawn(async move {
        tx.send("第一部分：".to_string()).await.unwrap();
        tx.send("快速追加1".to_string()).await.unwrap();
        tx.send("快速追加2".to_string()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(45)).await;
        tx.send(" -> 最终完整答案。".to_string()).await.unwrap();
    });

    let receipts =
        StreamingResponseRouter::deliver_stream(&adapter, "chat1", None, None, rx, 2, 10)
            .await
            .unwrap();
    producer.await.unwrap();

    assert_eq!(receipts.len(), 1);
    assert_eq!(mock.sent_messages().len(), 1);
    let edits = mock.edited_messages();
    assert!(!edits.is_empty());
    assert_eq!(
        edits.last().unwrap().1,
        "第一部分：快速追加1快速追加2 -> 最终完整答案。"
    );

    // 2. Overflow degradation: initial send + edit chunk 1 + extra continuation chunks.
    let mut small_caps = caps;
    small_caps.max_text_len = 32;
    let mock_overflow = Arc::new(MockAdapter::with_capabilities("default", small_caps));
    let adapter_overflow: Arc<dyn ChannelAdapter> = mock_overflow.clone();
    let (tx2, rx2) = mpsc::channel(16);
    tx2.send("Short start.".to_string()).await.unwrap();
    tx2.send("\n\nThis continuation pushes total length well beyond thirty-two chars.".to_string())
        .await
        .unwrap();
    drop(tx2);

    let receipts2 =
        StreamingResponseRouter::deliver_stream(&adapter_overflow, "chat2", None, None, rx2, 2, 10)
            .await
            .unwrap();
    assert!(receipts2.len() >= 2);
    assert!(mock_overflow.sent_messages().len() >= 2);

    // 3. Non-streaming adapter: buffers entire stream and sends once with zero edits.
    let mock_plain = Arc::new(MockAdapter::new("default"));
    let adapter_plain: Arc<dyn ChannelAdapter> = mock_plain.clone();
    let (tx3, rx3) = mpsc::channel(8);
    tx3.send("Hello ".to_string()).await.unwrap();
    tx3.send("World!".to_string()).await.unwrap();
    drop(tx3);
    let receipts3 =
        StreamingResponseRouter::deliver_stream(&adapter_plain, "chat3", None, None, rx3, 2, 10)
            .await
            .unwrap();
    assert_eq!(receipts3.len(), 1);
    assert_eq!(mock_plain.edited_messages().len(), 0);
    assert_eq!(
        mock_plain.sent_messages()[0].content.as_text(),
        "Hello World!"
    );
}

#[tokio::test]
async fn supervisor_e2e_mock_adapter_dedup_allowlist_commands_reconnect_and_dead_letter() {
    let mock = Arc::new(MockAdapter::new("default"));
    // Trigger 2 simulated disconnects before stabilizing to verify exponential backoff reconnect.
    mock.fail_run_times(2);

    let factory = Arc::new(MockAdapterFactory::new());
    factory.bind(mock.clone());
    let mut registry = ChannelRegistry::new();
    registry.register(factory);

    let supervisor = ChannelSupervisor::with_tuning(
        registry,
        SupervisorTuning {
            reconnect_initial_ms: 15,
            reconnect_max_ms: 80,
            healthy_reset_ms: 500,
            outbound_max_retries: 2,
            outbound_retry_base_ms: 10,
        },
    );

    let orch = Arc::new(EchoOrchestrator::new());
    let cfg = ChannelAccountConfig::from_partner_channel(
        "tutor_alpha",
        "mock",
        json!({
            "enabled": true,
            "allow_from": ["alice", "bob"]
        }),
    );

    let active = supervisor.start_partner("tutor_alpha".to_string(), vec![cfg], orch.clone());
    assert_eq!(active, vec!["mock".to_string()]);

    // Wait for reconnect retries to finish and reach Connected state.
    for _ in 0..40 {
        if let Some(snap) = supervisor.status_snapshot("tutor_alpha")
            && snap
                .channels
                .get("mock")
                .is_some_and(|h| h.state == ChannelConnectionState::Connected)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let snap_connected = supervisor.status_snapshot("tutor_alpha").unwrap();
    let mock_health = snap_connected.channels.get("mock").unwrap();
    assert_eq!(mock_health.state, ChannelConnectionState::Connected);
    assert!(
        mock_health.reconnect_count >= 2,
        "expected >=2 reconnects, got {}",
        mock_health.reconnect_count
    );

    // 1. Unauthorized sender dropped by allow_from.
    mock.inject_inbound(make_msg(
        "tutor_alpha",
        "mock",
        "default",
        "eve",
        "room1",
        "m_unauth",
        "hack me",
    ));
    // 2. Authorized message + duplicate replay with same message_id.
    mock.inject_inbound(make_msg(
        "tutor_alpha",
        "mock",
        "default",
        "alice",
        "room1",
        "m_dup_1",
        "Explain chain rule",
    ));
    mock.inject_inbound(make_msg(
        "tutor_alpha",
        "mock",
        "default",
        "alice",
        "room1",
        "m_dup_1",
        "Explain chain rule",
    ));
    // 3. Built-in /help command intercepted before LLM orchestrator.
    mock.inject_inbound(make_msg(
        "tutor_alpha",
        "mock",
        "default",
        "bob",
        "room2",
        "m_cmd_1",
        "/help@my_tutor_bot",
    ));

    // Wait for 2 processed turns (1 normal + 1 command; unauthorized + duplicate dropped).
    for _ in 0..40 {
        if supervisor
            .status_snapshot("tutor_alpha")
            .is_some_and(|s| s.messages_processed >= 2)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let sent = mock.sent_messages();
    assert_eq!(sent.len(), 2, "expected exactly 2 sent messages: {sent:?}");
    assert_eq!(
        sent[0].content.as_text(),
        "Echo[mock:room1]: Explain chain rule"
    );
    assert!(
        sent[1]
            .content
            .as_text()
            .contains("Available Partner commands:")
    );
    // Only the normal message hit handle_inbound; /help was intercepted.
    assert_eq!(orch.inbound_calls.load(Ordering::SeqCst), 1);

    // 4. Exhaust outbound retries -> verify dead-letter recording.
    mock.fail_send_times(5);
    mock.inject_inbound(make_msg(
        "tutor_alpha",
        "mock",
        "default",
        "alice",
        "room1",
        "m_dlq_1",
        "Trigger dead letter",
    ));
    for _ in 0..40 {
        if supervisor
            .status_snapshot("tutor_alpha")
            .is_some_and(|s| s.dead_letter_count >= 1)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let snap_dlq = supervisor.status_snapshot("tutor_alpha").unwrap();
    assert_eq!(snap_dlq.dead_letter_count, 1);
    let dls = supervisor.dead_letters("tutor_alpha");
    assert_eq!(dls.len(), 1);
    assert_eq!(dls[0].attempts, 2);
    assert_eq!(dls[0].conversation_id, "room1");
    assert_eq!(snap_dlq.channels["mock"].outbound_err, 1);

    // 5. Clean shutdown.
    let stopped = supervisor.stop_partner("tutor_alpha");
    assert_eq!(stopped, 1);
    assert!(!supervisor.is_running("tutor_alpha"));
    assert!(supervisor.status_snapshot("tutor_alpha").is_none());
}

#[tokio::test]
async fn webhook_adapter_hmac_verification_and_outbound_dispatch() {
    let received: Arc<AsyncMutex<Vec<Value>>> = Arc::new(AsyncMutex::new(Vec::new()));
    let app = Router::new()
        .route(
            "/hook-sink",
            post(
                |State(store): State<Arc<AsyncMutex<Vec<Value>>>>,
                 axum::Json(body): axum::Json<Value>| async move {
                    store.lock().await.push(body);
                    axum::Json(json!({ "ok": true }))
                },
            ),
        )
        .with_state(received.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let secret = "super-webhook-secret";
    let cfg = ChannelAccountConfig::from_partner_channel(
        "p_hook",
        "webhook",
        json!({
            "enabled": true,
            "secret": secret,
            "outbound_url": format!("http://{addr}/hook-sink")
        }),
    );
    let adapter = WebhookAdapter::from_config(&cfg).unwrap();

    let raw = br#"{"chat_id":"c_9","sender_id":"u_7","message_id":"w_1","text":"Solve x^2=4"}"#;
    let mut hasher = Sha256::new();
    hasher.update(secret.as_bytes());
    hasher.update(b":");
    hasher.update(raw);
    let sig: String = hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    assert!(verify_webhook_hmac_hex(
        secret,
        raw,
        &format!("sha256={sig}")
    ));
    assert!(!verify_webhook_hmac_hex(secret, raw, "sha256=deadbeef"));

    // Invalid signature rejected.
    let mut bad_headers = HashMap::new();
    bad_headers.insert("x-webhook-signature".to_string(), "sha256=0000".to_string());
    assert!(
        adapter
            .handle_webhook(&bad_headers, &HashMap::new(), raw)
            .await
            .is_err()
    );

    // Valid signature accepted and normalized.
    let mut ok_headers = HashMap::new();
    ok_headers.insert("X-Webhook-Signature".to_string(), format!("sha256={sig}"));
    let outcome = adapter
        .handle_webhook(&ok_headers, &HashMap::new(), raw)
        .await
        .unwrap();
    match outcome {
        WebhookOutcome::Message(msg) => {
            let msg = *msg;
            assert_eq!(msg.channel_id, "webhook");
            assert_eq!(msg.conversation_id, "c_9");
            assert_eq!(msg.sender_id, "u_7");
            assert_eq!(msg.message_id, "w_1");
            assert_eq!(msg.text(), "Solve x^2=4");
        }
        other => panic!("expected WebhookOutcome::Message, got {other:?}"),
    }

    // Outbound send POSTs to configured outbound_url.
    let mut out = OutboundMessage::text("webhook", "default", "c_9", "x = 2 or x = -2");
    out.metadata = json!({ "turn_id": "turn_42" });
    adapter.send(out).await.unwrap();

    let got = received.lock().await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0]["partner_id"], "p_hook");
    assert_eq!(got[0]["chat_id"], "c_9");
    assert_eq!(got[0]["text"], "x = 2 or x = -2");
    assert_eq!(got[0]["turn_id"], "turn_42");
}

#[tokio::test]
async fn telegram_and_matrix_adapters_e2e_via_default_supervisor() {
    #[derive(Clone, Default)]
    struct MockImState {
        tg_polled: Arc<AtomicUsize>,
        tg_sent: Arc<AsyncMutex<Vec<Value>>>,
        tg_edited: Arc<AsyncMutex<Vec<Value>>>,
        mx_polled: Arc<AtomicUsize>,
        mx_sent: Arc<AsyncMutex<Vec<Value>>>,
    }

    let state = MockImState::default();
    let app = Router::new()
        .route(
            "/botTOK/getUpdates",
            get(|State(st): State<MockImState>| async move {
                let n = st.tg_polled.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    axum::Json(json!({
                        "ok": true,
                        "result": [{
                            "update_id": 100,
                            "message": {
                                "message_id": 55,
                                "chat": { "id": 777 },
                                "from": { "id": 888 },
                                "text": "Explain Bayes theorem"
                            }
                        }]
                    }))
                } else {
                    axum::Json(json!({ "ok": true, "result": [] }))
                }
            }),
        )
        .route(
            "/botTOK/sendMessage",
            post(
                |State(st): State<MockImState>, axum::Json(v): axum::Json<Value>| async move {
                    st.tg_sent.lock().await.push(v);
                    axum::Json(json!({ "ok": true, "result": { "message_id": 901 } }))
                },
            ),
        )
        .route(
            "/botTOK/editMessageText",
            post(
                |State(st): State<MockImState>, axum::Json(v): axum::Json<Value>| async move {
                    st.tg_edited.lock().await.push(v);
                    axum::Json(json!({ "ok": true, "result": { "message_id": 901 } }))
                },
            ),
        )
        .route(
            "/_matrix/client/v3/sync",
            get(|State(st): State<MockImState>| async move {
                let n = st.mx_polled.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    axum::Json(json!({
                        "next_batch": "s_batch_2",
                        "rooms": {
                            "join": {
                                "!math:example.org": {
                                    "timeline": {
                                        "events": [{
                                            "type": "m.room.message",
                                            "sender": "@student:example.org",
                                            "event_id": "$ev_10",
                                            "content": { "body": "Derive sin(x)" }
                                        }]
                                    }
                                }
                            }
                        }
                    }))
                } else {
                    axum::Json(json!({ "next_batch": "s_batch_2", "rooms": { "join": {} } }))
                }
            }),
        )
        .route(
            "/_matrix/client/v3/rooms/{room}/send/m.room.message/{txn}",
            put(
                |State(st): State<MockImState>, axum::Json(v): axum::Json<Value>| async move {
                    st.mx_sent.lock().await.push(v);
                    axum::Json(json!({ "event_id": "$reply_1" }))
                },
            ),
        )
        .with_state(state.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let supervisor = ChannelSupervisor::with_defaults();
    let supported = supervisor.registry().supported_types();
    assert!(supported.contains(&"telegram"));
    assert!(supported.contains(&"matrix"));
    assert!(supported.contains(&"webhook"));
    assert!(supported.contains(&"mock"));

    let orch = Arc::new(EchoOrchestrator::new());
    let tg_cfg = ChannelAccountConfig::from_partner_channel(
        "p_dual",
        "telegram",
        json!({
            "enabled": true,
            "token": "TOK",
            "api_base": format!("http://{addr}"),
            "poll_timeout_secs": 0,
            "poll_interval_ms": 30
        }),
    );
    let mx_cfg = ChannelAccountConfig::from_partner_channel(
        "p_dual",
        "matrix",
        json!({
            "enabled": true,
            "homeserver": format!("http://{addr}"),
            "access_token": "syt_tok",
            "user_id": "@bot:example.org",
            "sync_timeout_ms": 0,
            "poll_interval_ms": 30
        }),
    );

    let active = supervisor.start_partner("p_dual".to_string(), vec![tg_cfg, mx_cfg], orch);
    assert_eq!(active.len(), 2);

    for _ in 0..50 {
        if !state.tg_sent.lock().await.is_empty() && !state.mx_sent.lock().await.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    let tg_replies = state.tg_sent.lock().await;
    assert_eq!(tg_replies.len(), 1);
    assert_eq!(tg_replies[0]["chat_id"], "777");
    assert_eq!(tg_replies[0]["reply_to_message_id"], 55);
    assert!(
        tg_replies[0]["text"]
            .as_str()
            .unwrap()
            .contains("Explain Bayes theorem")
    );

    let mx_replies = state.mx_sent.lock().await;
    assert_eq!(mx_replies.len(), 1);
    assert!(
        mx_replies[0]["body"]
            .as_str()
            .unwrap()
            .contains("Derive sin(x)")
    );

    // Also verify Telegram edit_message works directly through the live adapter handle.
    let tg_adapter = supervisor.get_adapter("p_dual", "telegram").unwrap();
    let receipt = deeptutor_partners::protocol::MessageReceipt {
        channel_id: "telegram".to_string(),
        conversation_id: "777".to_string(),
        message_id: "901".to_string(),
        sent_at: now_unix_secs(),
    };
    tg_adapter
        .edit_message(&receipt, "Updated streaming answer")
        .await
        .unwrap();
    assert_eq!(state.tg_edited.lock().await.len(), 1);
    assert_eq!(
        state.tg_edited.lock().await[0]["text"],
        "Updated streaming answer"
    );

    let snap = supervisor.status_snapshot("p_dual").unwrap();
    assert!(snap.running);
    assert_eq!(snap.messages_processed, 2);
    assert_eq!(
        snap.channels["telegram"].state,
        ChannelConnectionState::Connected
    );
    assert_eq!(
        snap.channels["matrix"].state,
        ChannelConnectionState::Connected
    );
    assert_eq!(snap.channels["telegram"].outbound_ok, 1);
    assert_eq!(snap.channels["matrix"].outbound_ok, 1);

    assert_eq!(supervisor.stop_partner("p_dual"), 2);
}
