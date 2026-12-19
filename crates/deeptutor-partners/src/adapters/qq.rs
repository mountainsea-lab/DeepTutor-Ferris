//! Native Rust `QqAdapter` (`Phase 2.5`):
//! QQ OpenAPI v2 Bot Gateway WebSocket + REST reply adapter:
//! - Cached OAuth2 AppAccessToken (`POST https://bots.qq.com/app/getAppAccessToken`)
//! - Gateway discovery (`GET /gateway`) + OP 10 Hello / OP 2 Identify / OP 1 Heartbeat /
//!   OP 0 Dispatch (`READY`, `C2C_MESSAGE_CREATE`, `GROUP_AT_MESSAGE_CREATE`,
//!   `AT_MESSAGE_CREATE`, `DIRECT_MESSAGE_CREATE`)
//! - Passive reply routing (`msg_id` + monotonic `msg_seq`) for C2C, Group, and Guild channels

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::Mutex as AsyncMutex;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter};
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

pub const QQ_AUTH_BASE: &str = "https://bots.qq.com";
pub const QQ_API_BASE_PROD: &str = "https://api.sgroup.qq.com";
pub const QQ_API_BASE_SANDBOX: &str = "https://sandbox.api.sgroup.qq.com";

/// `GROUP_AND_C2C_EVENT (1 << 25) | DIRECT_MESSAGE (1 << 12)` — matches `botpy.Intents`.
pub const QQ_DEFAULT_INTENTS: u64 = (1 << 25) | (1 << 12);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QqChatRoute {
    C2c,
    Group,
    GuildChannel,
    GuildDm,
}

pub struct QqAdapter {
    account_id: String,
    app_id: String,
    secret: String,
    auth_base: String,
    api_base: String,
    ws_url_override: String,
    use_markdown: bool,
    intents: u64,
    http: reqwest::Client,
    token_cache: Arc<AsyncMutex<Option<(String, Instant)>>>,
    chat_routes: Arc<Mutex<HashMap<String, QqChatRoute>>>,
    last_msg_ids: Arc<Mutex<HashMap<String, String>>>,
    msg_seq: AtomicU64,
}

impl QqAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let sandbox = config
            .raw
            .get("sandbox")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let auth_base = {
            let custom = config.str_field("auth_base");
            if custom.is_empty() {
                QQ_AUTH_BASE.to_string()
            } else {
                custom.trim_end_matches('/').to_string()
            }
        };
        let api_base = {
            let custom = config.str_field("api_base");
            if custom.is_empty() {
                if sandbox {
                    QQ_API_BASE_SANDBOX.to_string()
                } else {
                    QQ_API_BASE_PROD.to_string()
                }
            } else {
                custom.trim_end_matches('/').to_string()
            }
        };
        let use_markdown = config
            .str_field("msg_format")
            .eq_ignore_ascii_case("markdown");
        let intents = config
            .raw
            .get("intents")
            .and_then(Value::as_u64)
            .unwrap_or(QQ_DEFAULT_INTENTS);
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            account_id: config.account_id.clone(),
            app_id: config.str_field("app_id"),
            secret: config.str_field("secret"),
            auth_base,
            api_base,
            ws_url_override: config.str_field("ws_url"),
            use_markdown,
            intents,
            http,
            token_cache: Arc::new(AsyncMutex::new(None)),
            chat_routes: Arc::new(Mutex::new(HashMap::new())),
            last_msg_ids: Arc::new(Mutex::new(HashMap::new())),
            msg_seq: AtomicU64::new(1),
        })
    }

    async fn get_access_token(&self) -> Result<String, PartnerError> {
        {
            let guard = self.token_cache.lock().await;
            if let Some((tok, exp)) = guard.as_ref()
                && Instant::now() < *exp
            {
                return Ok(tok.clone());
            }
        }
        let url = format!("{}/app/getAppAccessToken", self.auth_base);
        let val: Value = self
            .http
            .post(&url)
            .json(&json!({
                "appId": self.app_id,
                "clientSecret": self.secret,
            }))
            .send()
            .await?
            .json()
            .await?;
        let token = val
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| PartnerError::Channel(format!("QQ getAppAccessToken error: {val}")))?
            .to_string();
        let expires_in = val
            .get("expires_in")
            .and_then(|v| {
                v.as_u64()
                    .or_else(|| v.as_str().and_then(|s| s.parse::<u64>().ok()))
            })
            .unwrap_or(7200)
            .saturating_sub(120)
            .max(60);
        *self.token_cache.lock().await = Some((
            token.clone(),
            Instant::now() + Duration::from_secs(expires_in),
        ));
        Ok(token)
    }

    async fn fetch_gateway_url(&self, token: &str) -> Result<String, PartnerError> {
        if !self.ws_url_override.is_empty() {
            return Ok(self.ws_url_override.clone());
        }
        let url = format!("{}/gateway", self.api_base);
        let resp = self
            .http
            .get(&url)
            .header("Authorization", format!("QQBot {token}"))
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "QQ GET /gateway HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        val.get("url")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .ok_or_else(|| PartnerError::Channel(format!("QQ /gateway missing url: {val}")))
    }

    fn parse_dispatch(
        &self,
        event_type: &str,
        data: &Value,
        partner_id: &str,
    ) -> Option<InboundMessage> {
        let content = data
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if content.is_empty() {
            return None;
        }
        let msg_id = data
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();

        let (route, conversation_id, sender_id, is_group) = match event_type {
            "GROUP_AT_MESSAGE_CREATE" => {
                let group_id = data
                    .get("group_openid")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let member_id = data
                    .pointer("/author/member_openid")
                    .or_else(|| data.pointer("/author/id"))
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_string();
                if group_id.is_empty() {
                    return None;
                }
                (QqChatRoute::Group, group_id, member_id, true)
            }
            "C2C_MESSAGE_CREATE" => {
                let user_id = data
                    .pointer("/author/user_openid")
                    .or_else(|| data.pointer("/author/id"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                if user_id.is_empty() {
                    return None;
                }
                (QqChatRoute::C2c, user_id.clone(), user_id, false)
            }
            "AT_MESSAGE_CREATE" => {
                let ch_id = data
                    .get("channel_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let uid = data
                    .pointer("/author/id")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_string();
                if ch_id.is_empty() {
                    return None;
                }
                (QqChatRoute::GuildChannel, ch_id, uid, true)
            }
            "DIRECT_MESSAGE_CREATE" => {
                let guild_id = data
                    .get("guild_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let uid = data
                    .pointer("/author/id")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
                    .to_string();
                if guild_id.is_empty() {
                    return None;
                }
                (QqChatRoute::GuildDm, guild_id, uid, false)
            }
            _ => return None,
        };

        {
            let mut routes = self.chat_routes.lock().unwrap_or_else(|e| e.into_inner());
            if routes.len() > 2048 {
                routes.clear();
            }
            routes.insert(conversation_id.clone(), route);
        }
        if !msg_id.is_empty() {
            let mut mids = self.last_msg_ids.lock().unwrap_or_else(|e| e.into_inner());
            if mids.len() > 2048 {
                mids.clear();
            }
            mids.insert(conversation_id.clone(), msg_id.clone());
        }

        Some(InboundMessage {
            channel_id: "qq".to_string(),
            account_id: self.account_id.clone(),
            partner_id: partner_id.to_string(),
            sender_id,
            conversation_id,
            thread_id: None,
            message_id: msg_id,
            content: MessageContent::text(content),
            timestamp: now_unix_secs(),
            is_group,
            metadata: sanitize_metadata(json!({ "event_type": event_type })),
        })
    }
}

impl ChannelAdapter for QqAdapter {
    fn channel_type(&self) -> &'static str {
        "qq"
    }

    fn account_id(&self) -> &str {
        &self.account_id
    }

    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            text: true,
            image: false,
            file: false,
            audio: false,
            video: false,
            rich_text: self.use_markdown,
            edit_message: false,
            reply_message: true,
            streaming: false,
            group_chat: true,
            max_text_len: 2000,
            stream_edit_interval_ms: 1_000,
        }
    }

    fn is_long_lived(&self) -> bool {
        (!self.app_id.is_empty() && !self.secret.is_empty()) || !self.ws_url_override.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if !self.is_long_lived() {
                return Ok(());
            }
            let token = self.get_access_token().await?;
            let ws_url = self.fetch_gateway_url(&token).await?;
            let (ws_stream, _) = tokio_tungstenite::connect_async(&ws_url)
                .await
                .map_err(|e| PartnerError::Channel(format!("QQ Gateway WS connect error: {e}")))?;

            let (mut write, mut read) = ws_stream.split();
            let mut last_seq: Option<u64> = None;
            let mut heartbeat_interval_ms: u64 = 41_250;
            let mut heartbeat_timer =
                tokio::time::interval(Duration::from_millis(heartbeat_interval_ms));
            heartbeat_timer.tick().await;
            let mut identified = false;

            loop {
                tokio::select! {
                    () = ctx.cancel.cancelled() => {
                        let _ = write.send(WsMessage::Close(None)).await;
                        return Ok(());
                    }
                    _ = heartbeat_timer.tick(), if identified => {
                        let hb = json!({ "op": 1, "d": last_seq });
                        write
                            .send(WsMessage::Text(hb.to_string().into()))
                            .await
                            .map_err(|e| PartnerError::Channel(format!("QQ heartbeat send error: {e}")))?;
                    }
                    maybe_msg = read.next() => {
                        let Some(ws_res) = maybe_msg else {
                            return Err(PartnerError::Channel("QQ Gateway WS closed".into()));
                        };
                        let ws_msg = ws_res.map_err(|e| {
                            PartnerError::Channel(format!("QQ Gateway read error: {e}"))
                        })?;
                        match ws_msg {
                            WsMessage::Text(txt) => {
                                let frame: Value = match serde_json::from_str(&txt) {
                                    Ok(v) => v,
                                    Err(_) => continue,
                                };
                                ctx.touch_event();
                                if let Some(s) = frame.get("s").and_then(Value::as_u64) {
                                    last_seq = Some(s);
                                }
                                let op = frame.get("op").and_then(Value::as_i64).unwrap_or(-1);
                                match op {
                                    10 => {
                                        // Hello -> configure heartbeat and send OP 2 Identify.
                                        if let Some(iv) = frame
                                            .pointer("/d/heartbeat_interval")
                                            .and_then(Value::as_u64)
                                            .filter(|&v| v > 0)
                                        {
                                            heartbeat_interval_ms = iv;
                                            heartbeat_timer = tokio::time::interval(
                                                Duration::from_millis(heartbeat_interval_ms),
                                            );
                                            heartbeat_timer.tick().await;
                                        }
                                        let identify = json!({
                                            "op": 2,
                                            "d": {
                                                "token": format!("QQBot {token}"),
                                                "intents": self.intents,
                                                "shard": [0, 1],
                                                "properties": {
                                                    "$os": "rust",
                                                    "$browser": "deeptutor",
                                                    "$device": "deeptutor"
                                                }
                                            }
                                        });
                                        write
                                            .send(WsMessage::Text(identify.to_string().into()))
                                            .await
                                            .map_err(|e| PartnerError::Channel(format!("QQ Identify error: {e}")))?;
                                        identified = true;
                                    }
                                    0 => {
                                        // Dispatch event
                                        let ev_type = frame.get("t").and_then(Value::as_str).unwrap_or("");
                                        if ev_type == "READY" {
                                            ctx.mark_connected();
                                        } else if let Some(d) = frame.get("d")
                                            && let Some(inbound) = self.parse_dispatch(ev_type, d, &ctx.partner_id)
                                            && ctx.inbound_tx.send(inbound).await.is_err()
                                        {
                                            return Ok(());
                                        }
                                    }
                                    7 => {
                                        return Err(PartnerError::Channel("QQ Gateway OP 7 Reconnect".into()));
                                    }
                                    9 => {
                                        return Err(PartnerError::Channel("QQ Gateway OP 9 Invalid Session".into()));
                                    }
                                    11 => {
                                        // Heartbeat ACK
                                    }
                                    _ => {}
                                }
                            }
                            WsMessage::Ping(p) => {
                                let _ = write.send(WsMessage::Pong(p)).await;
                            }
                            WsMessage::Close(_) => {
                                return Err(PartnerError::Channel("QQ Gateway closed by server".into()));
                            }
                            _ => {}
                        }
                    }
                }
            }
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            let token = self.get_access_token().await?;
            let route = self
                .chat_routes
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&message.conversation_id)
                .copied()
                .unwrap_or(QqChatRoute::C2c);
            let msg_id = message.reply_to.clone().or_else(|| {
                self.last_msg_ids
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .get(&message.conversation_id)
                    .cloned()
            });
            let seq = self.msg_seq.fetch_add(1, Ordering::Relaxed);
            let text = message.content.as_text();

            let (url, mut payload) = match route {
                QqChatRoute::Group => (
                    format!(
                        "{}/v2/groups/{}/messages",
                        self.api_base, message.conversation_id
                    ),
                    json!({ "msg_seq": seq }),
                ),
                QqChatRoute::C2c => (
                    format!(
                        "{}/v2/users/{}/messages",
                        self.api_base, message.conversation_id
                    ),
                    json!({ "msg_seq": seq }),
                ),
                QqChatRoute::GuildChannel => (
                    format!(
                        "{}/channels/{}/messages",
                        self.api_base, message.conversation_id
                    ),
                    json!({}),
                ),
                QqChatRoute::GuildDm => (
                    format!("{}/dms/{}/messages", self.api_base, message.conversation_id),
                    json!({}),
                ),
            };

            if matches!(route, QqChatRoute::Group | QqChatRoute::C2c) {
                if self.use_markdown {
                    payload["msg_type"] = json!(2);
                    payload["markdown"] = json!({ "content": text });
                } else {
                    payload["msg_type"] = json!(0);
                    payload["content"] = json!(text);
                }
            } else {
                payload["content"] = json!(text);
            }

            if let Some(mid) = msg_id.filter(|s| !s.trim().is_empty()) {
                payload["msg_id"] = json!(mid);
            }

            let resp = self
                .http
                .post(&url)
                .header("Authorization", format!("QQBot {token}"))
                .json(&payload)
                .send()
                .await?;
            if !resp.status().is_success() {
                return Err(PartnerError::Channel(format!(
                    "QQ send message HTTP {}",
                    resp.status()
                )));
            }
            let val: Value = resp.json().await.unwrap_or(json!({}));
            let external_id = val
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            Ok(MessageReceipt {
                channel_id: "qq".to_string(),
                conversation_id: message.conversation_id,
                message_id: external_id,
                sent_at: now_unix_secs(),
            })
        })
    }
}

pub struct QqAdapterFactory;

impl AdapterFactory for QqAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "qq"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(QqAdapter::from_config(config)?))
    }
}
