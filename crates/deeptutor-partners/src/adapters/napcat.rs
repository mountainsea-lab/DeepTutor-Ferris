//! Native Rust `NapCatAdapter` (`Phase 3.5`):
//! OneBot v11 WebSocket client for personal QQ accounts via NapCat / Lagrange / LLOneBot:
//! - Optional `Authorization: Bearer <access_token>` WS upgrade header
//! - `get_login_info` handshake resolving `self_id`
//! - OneBot v11 array segment & plain string parsing (`text`, `at`, `reply`, `image`, `face`)
//! - Live `send_group_msg` / `send_private_msg` action dispatch over WebSocket

use std::sync::{Arc, Mutex};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use uuid::Uuid;

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter};
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

pub struct NapCatAdapter {
    account_id: String,
    ws_url: String,
    access_token: String,
    group_policy: String,
    self_id: Arc<Mutex<Option<i64>>>,
    ws_outbound: Arc<Mutex<Option<mpsc::UnboundedSender<String>>>>,
}

impl NapCatAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let group_policy = {
            let p = config.str_field("group_policy");
            if p.is_empty() {
                "open".to_string()
            } else {
                p.to_ascii_lowercase()
            }
        };
        Ok(Self {
            account_id: config.account_id.clone(),
            ws_url: config.str_field("ws_url"),
            access_token: config.str_field("access_token"),
            group_policy,
            self_id: Arc::new(Mutex::new(None)),
            ws_outbound: Arc::new(Mutex::new(None)),
        })
    }

    fn parse_message_event(&self, ev: &Value, partner_id: &str) -> Option<InboundMessage> {
        let message_type = ev.get("message_type").and_then(Value::as_str)?;
        if message_type != "group" && message_type != "private" {
            return None;
        }
        let user_id = ev.get("user_id").and_then(Value::as_i64)?;
        let self_id = *self.self_id.lock().unwrap_or_else(|e| e.into_inner());
        if self_id == Some(user_id) {
            return None;
        }

        let (text, mentioned_self) = self.extract_segments(ev.get("message")?, self_id);
        if text.is_empty() {
            return None;
        }

        let (conversation_id, is_group) = if message_type == "group" {
            let group_id = ev.get("group_id").and_then(Value::as_i64)?;
            if self.group_policy == "mention" && !mentioned_self {
                return None;
            }
            (format!("group:{group_id}"), true)
        } else {
            (format!("private:{user_id}"), false)
        };

        let message_id = ev
            .get("message_id")
            .map(|v| v.to_string())
            .unwrap_or_default();
        let nickname = ev
            .pointer("/sender/card")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .or_else(|| ev.pointer("/sender/nickname").and_then(Value::as_str))
            .unwrap_or("");

        Some(InboundMessage {
            channel_id: "napcat".to_string(),
            account_id: self.account_id.clone(),
            partner_id: partner_id.to_string(),
            sender_id: user_id.to_string(),
            conversation_id,
            thread_id: None,
            message_id,
            content: MessageContent::text(text),
            timestamp: now_unix_secs(),
            is_group,
            metadata: sanitize_metadata(json!({
                "message_type": message_type,
                "nickname": nickname,
            })),
        })
    }

    fn extract_segments(&self, raw: &Value, self_id: Option<i64>) -> (String, bool) {
        if let Some(s) = raw.as_str() {
            return (s.trim().to_string(), false);
        }
        let Some(arr) = raw.as_array() else {
            return (String::new(), false);
        };
        let self_str = self_id.map(|id| id.to_string());
        let mut parts = Vec::new();
        let mut mentioned_self = false;
        for seg in arr {
            let stype = seg.get("type").and_then(Value::as_str).unwrap_or("");
            let data = seg.get("data");
            match stype {
                "text" => {
                    if let Some(t) = data.and_then(|d| d.get("text")).and_then(Value::as_str)
                        && !t.trim().is_empty()
                    {
                        parts.push(t.trim().to_string());
                    }
                }
                "at" => {
                    let qq = data
                        .and_then(|d| d.get("qq"))
                        .map(|v| match v {
                            Value::String(s) => s.clone(),
                            other => other.to_string(),
                        })
                        .unwrap_or_default();
                    if self_str.as_deref() == Some(qq.as_str()) {
                        mentioned_self = true;
                    } else if !qq.is_empty() {
                        parts.push(format!("@{qq}"));
                    }
                }
                "image" => parts.push("[image]".to_string()),
                "face" => {
                    let fid = data
                        .and_then(|d| d.get("id"))
                        .map(|v| v.to_string())
                        .unwrap_or_default();
                    parts.push(format!("[face:{fid}]"));
                }
                _ => {}
            }
        }
        (parts.join(" ").trim().to_string(), mentioned_self)
    }
}

impl ChannelAdapter for NapCatAdapter {
    fn channel_type(&self) -> &'static str {
        "napcat"
    }

    fn account_id(&self) -> &str {
        &self.account_id
    }

    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            text: true,
            image: true,
            file: false,
            audio: false,
            video: false,
            rich_text: false,
            edit_message: false,
            reply_message: true,
            streaming: false,
            group_chat: true,
            max_text_len: 4000,
            stream_edit_interval_ms: 1_000,
        }
    }

    fn is_long_lived(&self) -> bool {
        !self.ws_url.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if self.ws_url.is_empty() {
                return Ok(());
            }
            let mut req = self.ws_url.as_str().into_client_request().map_err(|e| {
                PartnerError::Channel(format!("NapCat invalid ws_url `{}`: {e}", self.ws_url))
            })?;
            if !self.access_token.is_empty()
                && let Ok(val) = HeaderValue::from_str(&format!("Bearer {}", self.access_token))
            {
                req.headers_mut().insert("Authorization", val);
            }

            let (ws_stream, _) = tokio_tungstenite::connect_async(req)
                .await
                .map_err(|e| PartnerError::Channel(format!("NapCat WS connect error: {e}")))?;
            let (mut write, mut read) = ws_stream.split();

            let login_echo = format!("login_{}", &Uuid::new_v4().simple().to_string()[..10]);
            let login_req = json!({
                "action": "get_login_info",
                "params": {},
                "echo": login_echo,
            });
            write
                .send(WsMessage::Text(login_req.to_string().into()))
                .await
                .map_err(|e| PartnerError::Channel(format!("NapCat get_login_info failed: {e}")))?;

            let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
            *self.ws_outbound.lock().unwrap_or_else(|e| e.into_inner()) = Some(out_tx);

            let result = loop {
                tokio::select! {
                    () = ctx.cancel.cancelled() => {
                        let _ = write.send(WsMessage::Close(None)).await;
                        break Ok(());
                    }
                    maybe_out = out_rx.recv() => {
                        if let Some(payload) = maybe_out
                            && let Err(e) = write.send(WsMessage::Text(payload.into())).await
                        {
                            break Err(PartnerError::Channel(format!("NapCat WS write error: {e}")));
                        }
                    }
                    maybe_msg = read.next() => {
                        let Some(ws_res) = maybe_msg else {
                            break Err(PartnerError::Channel("NapCat WS closed".into()));
                        };
                        let ws_msg = match ws_res {
                            Ok(m) => m,
                            Err(e) => break Err(PartnerError::Channel(format!("NapCat WS read error: {e}"))),
                        };
                        match ws_msg {
                            WsMessage::Text(txt) => {
                                let frame: Value = match serde_json::from_str(&txt) {
                                    Ok(v) => v,
                                    Err(_) => continue,
                                };
                                ctx.touch_event();
                                if let Some(sid) = frame.get("self_id").and_then(Value::as_i64) {
                                    *self.self_id.lock().unwrap_or_else(|e| e.into_inner()) = Some(sid);
                                }
                                if frame.get("echo").and_then(Value::as_str) == Some(login_echo.as_str()) {
                                    if let Some(uid) = frame.pointer("/data/user_id").and_then(Value::as_i64) {
                                        *self.self_id.lock().unwrap_or_else(|e| e.into_inner()) = Some(uid);
                                    }
                                    ctx.mark_connected();
                                    continue;
                                }
                                if frame.get("post_type").and_then(Value::as_str) == Some("message")
                                    && let Some(inbound) = self.parse_message_event(&frame, &ctx.partner_id)
                                    && ctx.inbound_tx.send(inbound).await.is_err()
                                {
                                    break Ok(());
                                }
                            }
                            WsMessage::Ping(p) => {
                                let _ = write.send(WsMessage::Pong(p)).await;
                            }
                            WsMessage::Close(_) => {
                                break Err(PartnerError::Channel("NapCat WS closed by server".into()));
                            }
                            _ => {}
                        }
                    }
                }
            };

            *self.ws_outbound.lock().unwrap_or_else(|e| e.into_inner()) = None;
            result
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            let tx = self
                .ws_outbound
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .ok_or_else(|| PartnerError::Channel("NapCat WebSocket not connected".into()))?;

            let echo = format!("send_{}", &Uuid::new_v4().simple().to_string()[..10]);
            let text = message.content.as_text();
            let mut segments = Vec::new();
            if let Some(ref reply_id) = message.reply_to
                && !reply_id.trim().is_empty()
            {
                segments.push(json!({ "type": "reply", "data": { "id": reply_id } }));
            }
            segments.push(json!({ "type": "text", "data": { "text": text } }));

            let frame = if let Some(gid_str) = message.conversation_id.strip_prefix("group:") {
                let gid = gid_str.parse::<i64>().unwrap_or(0);
                json!({
                    "action": "send_group_msg",
                    "params": { "group_id": gid, "message": segments },
                    "echo": echo,
                })
            } else {
                let uid_str = message
                    .conversation_id
                    .strip_prefix("private:")
                    .unwrap_or(&message.conversation_id);
                let uid = uid_str.parse::<i64>().unwrap_or(0);
                json!({
                    "action": "send_private_msg",
                    "params": { "user_id": uid, "message": segments },
                    "echo": echo,
                })
            };

            tx.send(frame.to_string())
                .map_err(|_| PartnerError::Channel("NapCat WS outbound channel closed".into()))?;
            Ok(MessageReceipt {
                channel_id: "napcat".to_string(),
                conversation_id: message.conversation_id,
                message_id: echo,
                sent_at: now_unix_secs(),
            })
        })
    }
}

pub struct NapCatAdapterFactory;

impl AdapterFactory for NapCatAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "napcat"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(NapCatAdapter::from_config(config)?))
    }
}
