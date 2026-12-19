//! Native Rust `DiscordAdapter` (`Phase 3.1`):
//! - Discord Gateway v10 WebSocket (`OP 10 Hello`, `OP 2 Identify`, `OP 1 Heartbeat`,
//!   `OP 0 Dispatch` `READY` + `MESSAGE_CREATE`, `OP 7/9` reconnect)
//! - REST API v10 outbound delivery (`POST /channels/{id}/messages` with reply references & 429 retry)
//!   and progressive streaming edits (`PATCH /channels/{id}/messages/{msg_id}`)

use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter};
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

pub const DISCORD_API_BASE: &str = "https://discord.com/api/v10";
pub const DISCORD_GATEWAY_URL: &str = "wss://gateway.discord.gg/?v=10&encoding=json";
/// `GUILDS (1) | GUILD_MESSAGES (512) | DIRECT_MESSAGES (4096) | MESSAGE_CONTENT (32768) = 37377`.
pub const DISCORD_DEFAULT_INTENTS: u64 = 37_377;

pub struct DiscordAdapter {
    account_id: String,
    token: String,
    api_base: String,
    gateway_url: String,
    intents: u64,
    group_policy: String,
    http: reqwest::Client,
    bot_user_id: Arc<Mutex<Option<String>>>,
}

impl DiscordAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let api_base = {
            let custom = config.str_field("api_base");
            if custom.is_empty() {
                DISCORD_API_BASE.to_string()
            } else {
                custom.trim_end_matches('/').to_string()
            }
        };
        let gateway_url = {
            let custom = config.str_field("gateway_url");
            if custom.is_empty() {
                DISCORD_GATEWAY_URL.to_string()
            } else {
                custom
            }
        };
        let intents = config
            .raw
            .get("intents")
            .and_then(Value::as_u64)
            .unwrap_or(DISCORD_DEFAULT_INTENTS);
        let group_policy = {
            let p = config.str_field("group_policy");
            if p.is_empty() {
                "open".to_string()
            } else {
                p.to_ascii_lowercase()
            }
        };
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            account_id: config.account_id.clone(),
            token: config.str_field("token"),
            api_base,
            gateway_url,
            intents,
            group_policy,
            http,
            bot_user_id: Arc::new(Mutex::new(None)),
        })
    }

    async fn api_request(
        &self,
        method: reqwest::Method,
        url: &str,
        payload: &Value,
    ) -> Result<Value, PartnerError> {
        for _ in 0..3 {
            let resp = self
                .http
                .request(method.clone(), url)
                .header("Authorization", format!("Bot {}", self.token))
                .json(payload)
                .send()
                .await?;
            if resp.status().as_u16() == 429 {
                let data: Value = resp.json().await.unwrap_or(json!({}));
                let retry_after = data
                    .get("retry_after")
                    .and_then(Value::as_f64)
                    .unwrap_or(1.0)
                    .clamp(0.05, 10.0);
                tokio::time::sleep(Duration::from_secs_f64(retry_after)).await;
                continue;
            }
            if !resp.status().is_success() {
                return Err(PartnerError::Channel(format!(
                    "Discord REST HTTP {}",
                    resp.status()
                )));
            }
            return Ok(resp.json().await.unwrap_or(json!({})));
        }
        Err(PartnerError::Channel(
            "Discord REST rate limit retries exhausted".into(),
        ))
    }

    fn parse_message_create(&self, d: &Value, partner_id: &str) -> Option<InboundMessage> {
        if d.pointer("/author/bot").and_then(Value::as_bool) == Some(true) {
            return None;
        }
        let sender_id = d
            .pointer("/author/id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let bot_id = self
            .bot_user_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(ref bid) = bot_id
            && sender_id == *bid
        {
            return None;
        }

        let channel_id = d
            .get("channel_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if channel_id.is_empty() {
            return None;
        }
        let is_group = d.get("guild_id").and_then(Value::as_str).is_some();
        let raw_content = d.get("content").and_then(Value::as_str).unwrap_or("");

        // Enforce `group_policy == "mention"` for guild channels.
        let mut content = raw_content.to_string();
        if let Some(ref bid) = bot_id {
            let mention_a = format!("<@{bid}>");
            let mention_b = format!("<@!{bid}>");
            let mentioned = raw_content.contains(&mention_a)
                || raw_content.contains(&mention_b)
                || d.get("mentions")
                    .and_then(Value::as_array)
                    .is_some_and(|arr| {
                        arr.iter()
                            .any(|u| u.get("id").and_then(Value::as_str) == Some(bid.as_str()))
                    });
            if is_group && self.group_policy == "mention" && !mentioned {
                return None;
            }
            content = content.replace(&mention_a, "").replace(&mention_b, "");
        }

        let content = content.trim().to_string();
        if content.is_empty() {
            return None;
        }
        let message_id = d
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();

        Some(InboundMessage {
            channel_id: "discord".to_string(),
            account_id: self.account_id.clone(),
            partner_id: partner_id.to_string(),
            sender_id,
            conversation_id: channel_id,
            thread_id: None,
            message_id,
            content: MessageContent::text(content),
            timestamp: now_unix_secs(),
            is_group,
            metadata: sanitize_metadata(json!({
                "guild_id": d.get("guild_id").cloned().unwrap_or(Value::Null),
                "username": d.pointer("/author/username").cloned().unwrap_or(Value::Null),
            })),
        })
    }
}

impl ChannelAdapter for DiscordAdapter {
    fn channel_type(&self) -> &'static str {
        "discord"
    }

    fn account_id(&self) -> &str {
        &self.account_id
    }

    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            text: true,
            image: true,
            file: true,
            audio: false,
            video: false,
            rich_text: true,
            edit_message: true,
            reply_message: true,
            streaming: true,
            group_chat: true,
            max_text_len: 2000,
            stream_edit_interval_ms: 800,
        }
    }

    fn is_long_lived(&self) -> bool {
        !self.token.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if self.token.is_empty() {
                return Ok(());
            }
            let (ws_stream, _) = tokio_tungstenite::connect_async(&self.gateway_url)
                .await
                .map_err(|e| PartnerError::Channel(format!("Discord Gateway WS error: {e}")))?;

            let (mut write, mut read) = ws_stream.split();
            let mut last_seq: Option<u64> = None;
            let mut hb_timer = tokio::time::interval(Duration::from_millis(41_250));
            hb_timer.tick().await;
            let mut identified = false;

            loop {
                tokio::select! {
                    () = ctx.cancel.cancelled() => {
                        let _ = write.send(WsMessage::Close(None)).await;
                        return Ok(());
                    }
                    _ = hb_timer.tick(), if identified => {
                        let hb = json!({ "op": 1, "d": last_seq });
                        write
                            .send(WsMessage::Text(hb.to_string().into()))
                            .await
                            .map_err(|e| PartnerError::Channel(format!("Discord heartbeat failed: {e}")))?;
                    }
                    maybe_msg = read.next() => {
                        let Some(ws_res) = maybe_msg else {
                            return Err(PartnerError::Channel("Discord Gateway WS closed".into()));
                        };
                        let ws_msg = ws_res.map_err(|e| {
                            PartnerError::Channel(format!("Discord Gateway read error: {e}"))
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
                                        if let Some(iv) = frame
                                            .pointer("/d/heartbeat_interval")
                                            .and_then(Value::as_u64)
                                            .filter(|&v| v > 0)
                                        {
                                            hb_timer = tokio::time::interval(Duration::from_millis(iv));
                                            hb_timer.tick().await;
                                        }
                                        let identify = json!({
                                            "op": 2,
                                            "d": {
                                                "token": self.token,
                                                "intents": self.intents,
                                                "properties": {
                                                    "os": "rust",
                                                    "browser": "deeptutor",
                                                    "device": "deeptutor"
                                                }
                                            }
                                        });
                                        write
                                            .send(WsMessage::Text(identify.to_string().into()))
                                            .await
                                            .map_err(|e| PartnerError::Channel(format!("Discord Identify error: {e}")))?;
                                        identified = true;
                                    }
                                    0 => {
                                        let t = frame.get("t").and_then(Value::as_str).unwrap_or("");
                                        if t == "READY" {
                                            if let Some(uid) = frame.pointer("/d/user/id").and_then(Value::as_str) {
                                                *self.bot_user_id.lock().unwrap_or_else(|e| e.into_inner()) = Some(uid.to_string());
                                            }
                                            ctx.mark_connected();
                                        } else if t == "MESSAGE_CREATE"
                                            && let Some(d) = frame.get("d")
                                            && let Some(inbound) = self.parse_message_create(d, &ctx.partner_id)
                                            && ctx.inbound_tx.send(inbound).await.is_err()
                                        {
                                            return Ok(());
                                        }
                                    }
                                    7 => {
                                        return Err(PartnerError::Channel("Discord OP 7 Reconnect".into()));
                                    }
                                    9 => {
                                        return Err(PartnerError::Channel("Discord OP 9 Invalid Session".into()));
                                    }
                                    11 => {}
                                    _ => {}
                                }
                            }
                            WsMessage::Ping(p) => {
                                let _ = write.send(WsMessage::Pong(p)).await;
                            }
                            WsMessage::Close(_) => {
                                return Err(PartnerError::Channel("Discord Gateway closed by server".into()));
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
            let url = format!(
                "{}/channels/{}/messages",
                self.api_base, message.conversation_id
            );
            let mut payload = json!({ "content": message.content.as_text() });
            if let Some(ref reply_id) = message.reply_to
                && !reply_id.trim().is_empty()
            {
                payload["message_reference"] = json!({ "message_id": reply_id });
                payload["allowed_mentions"] = json!({ "replied_user": false });
            }
            let val = self
                .api_request(reqwest::Method::POST, &url, &payload)
                .await?;
            let message_id = val
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            Ok(MessageReceipt {
                channel_id: "discord".to_string(),
                conversation_id: message.conversation_id,
                message_id,
                sent_at: now_unix_secs(),
            })
        })
    }

    fn edit_message(
        &self,
        receipt: &MessageReceipt,
        new_text: &str,
    ) -> BoxFuture<'_, Result<(), PartnerError>> {
        let url = format!(
            "{}/channels/{}/messages/{}",
            self.api_base, receipt.conversation_id, receipt.message_id
        );
        let payload = json!({ "content": new_text });
        Box::pin(async move {
            let _ = self
                .api_request(reqwest::Method::PATCH, &url, &payload)
                .await?;
            Ok(())
        })
    }
}

pub struct DiscordAdapterFactory;

impl AdapterFactory for DiscordAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "discord"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(DiscordAdapter::from_config(config)?))
    }
}
