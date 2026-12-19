//! Native Rust `DingTalkAdapter` (`Phase 2.2`):
//! - Stream Mode WebSocket long connection (`/v1.0/gateway/connections/open` -> WSS JSON)
//! - Immediate `SYSTEM/ping` Pong & `CALLBACK` ACK frames
//! - Automatic `sessionWebhook` caching + DingTalk OpenAPI v1.0 (`oToMessages` / `groupMessages`)
//!   + signed Custom Robot Webhook fallback

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::Mutex as AsyncMutex;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter, WebhookOutcome};
use crate::channels::constant_time_eq;
use crate::domestic::DomesticImClient;
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

pub const DINGTALK_CHATBOT_TOPIC: &str = "/v1.0/im/bot/messages/get";

pub struct DingTalkAdapter {
    partner_id: String,
    account_id: String,
    client_id: String,
    client_secret: String,
    api_base: String,
    ws_url_override: String,
    webhook_url: String,
    webhook_secret: String,
    http: reqwest::Client,
    token_cache: Arc<AsyncMutex<Option<(String, Instant)>>>,
    /// `conversation_id -> (session_webhook_url, expires_at_secs)`
    session_webhooks: Arc<Mutex<HashMap<String, (String, i64)>>>,
}

impl DingTalkAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let api_base = {
            let custom = config.str_field("api_base");
            if custom.is_empty() {
                "https://api.dingtalk.com".to_string()
            } else {
                custom.trim_end_matches('/').to_string()
            }
        };
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            partner_id: config.partner_id.clone(),
            account_id: config.account_id.clone(),
            client_id: config.str_field("client_id"),
            client_secret: config.str_field("client_secret"),
            api_base,
            ws_url_override: config.str_field("ws_url"),
            webhook_url: config.str_field("webhook_url"),
            webhook_secret: config.str_field("webhook_secret"),
            http,
            token_cache: Arc::new(AsyncMutex::new(None)),
            session_webhooks: Arc::new(Mutex::new(HashMap::new())),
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
        let url = format!("{}/v1.0/oauth2/accessToken", self.api_base);
        let resp = self
            .http
            .post(&url)
            .json(&json!({
                "appKey": self.client_id,
                "appSecret": self.client_secret,
            }))
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "DingTalk oauth2 accessToken HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        let token = val
            .get("accessToken")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| PartnerError::Channel(format!("DingTalk missing accessToken: {val}")))?
            .to_string();
        let expire_secs = val
            .get("expireIn")
            .and_then(Value::as_u64)
            .unwrap_or(7200)
            .saturating_sub(60)
            .max(60);
        *self.token_cache.lock().await = Some((
            token.clone(),
            Instant::now() + Duration::from_secs(expire_secs),
        ));
        Ok(token)
    }

    async fn open_stream_connection(&self) -> Result<String, PartnerError> {
        if !self.ws_url_override.is_empty() {
            return Ok(self.ws_url_override.clone());
        }
        let url = format!("{}/v1.0/gateway/connections/open", self.api_base);
        let resp = self
            .http
            .post(&url)
            .json(&json!({
                "clientId": self.client_id,
                "clientSecret": self.client_secret,
                "subscriptions": [
                    { "type": "CALLBACK", "topic": DINGTALK_CHATBOT_TOPIC }
                ],
                "ua": "deeptutor-rust/0.1",
            }))
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "DingTalk gateway/connections/open HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        let endpoint = val
            .get("endpoint")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| PartnerError::Channel(format!("DingTalk missing endpoint: {val}")))?;
        let ticket = val
            .get("ticket")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| PartnerError::Channel(format!("DingTalk missing ticket: {val}")))?;
        let sep = if endpoint.contains('?') { '&' } else { '?' };
        Ok(format!("{endpoint}{sep}ticket={ticket}"))
    }

    fn cache_session_webhook(&self, conv_id: &str, url: &str, expired_ms: Option<i64>) {
        if url.trim().is_empty() {
            return;
        }
        let now = now_unix_secs();
        let exp = expired_ms
            .map(|ms| if ms > 10_000_000_000 { ms / 1000 } else { ms })
            .unwrap_or(now + 3600);
        let mut map = self
            .session_webhooks
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if map.len() > 1024 {
            map.retain(|_, (_, ts)| *ts > now);
        }
        map.insert(conv_id.to_string(), (url.trim().to_string(), exp));
    }

    fn lookup_session_webhook(&self, conv_id: &str) -> Option<String> {
        let now = now_unix_secs();
        let map = self
            .session_webhooks
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        map.get(conv_id)
            .filter(|(_, exp)| *exp > now)
            .map(|(url, _)| url.clone())
    }

    fn parse_chatbot_data(&self, data: &Value, partner_id: &str) -> Option<InboundMessage> {
        let text = data
            .pointer("/text/content")
            .or_else(|| data.pointer("/content/recognition"))
            .or_else(|| data.get("content"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if text.is_empty() {
            return None;
        }

        let sender_id = data
            .get("senderStaffId")
            .or_else(|| data.get("senderId"))
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        let sender_nick = data
            .get("senderNick")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let conv_type = data
            .get("conversationType")
            .and_then(Value::as_str)
            .unwrap_or("1");
        let raw_conv_id = data
            .get("conversationId")
            .or_else(|| data.get("openConversationId"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let is_group = conv_type == "2" && !raw_conv_id.is_empty();
        let conversation_id = if is_group {
            format!("group:{raw_conv_id}")
        } else {
            sender_id.clone()
        };

        if let Some(sw) = data.get("sessionWebhook").and_then(Value::as_str) {
            let exp_ms = data
                .get("sessionWebhookExpiredTime")
                .and_then(Value::as_i64);
            self.cache_session_webhook(&conversation_id, sw, exp_ms);
        }

        let message_id = data
            .get("msgId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();

        Some(InboundMessage {
            channel_id: "dingtalk".to_string(),
            account_id: self.account_id.clone(),
            partner_id: partner_id.to_string(),
            sender_id,
            conversation_id,
            thread_id: None,
            message_id,
            content: MessageContent::text(text),
            timestamp: now_unix_secs(),
            is_group,
            metadata: sanitize_metadata(json!({
                "sender_name": sender_nick,
                "conversation_type": conv_type,
            })),
        })
    }
}

impl ChannelAdapter for DingTalkAdapter {
    fn channel_type(&self) -> &'static str {
        "dingtalk"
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
            edit_message: false,
            reply_message: false,
            streaming: false,
            group_chat: true,
            max_text_len: 10_000,
            stream_edit_interval_ms: 1_000,
        }
    }

    fn is_long_lived(&self) -> bool {
        (!self.client_id.is_empty() && !self.client_secret.is_empty())
            || !self.ws_url_override.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if !self.is_long_lived() {
                return Ok(());
            }
            let ws_url = self.open_stream_connection().await?;
            let (ws_stream, _) = tokio_tungstenite::connect_async(&ws_url)
                .await
                .map_err(|e| PartnerError::Channel(format!("DingTalk Stream WS error: {e}")))?;

            ctx.mark_connected();
            let (mut write, mut read) = ws_stream.split();

            loop {
                tokio::select! {
                    () = ctx.cancel.cancelled() => {
                        let _ = write.send(WsMessage::Close(None)).await;
                        return Ok(());
                    }
                    maybe_msg = read.next() => {
                        let Some(ws_res) = maybe_msg else {
                            return Err(PartnerError::Channel("DingTalk Stream WS closed".into()));
                        };
                        let ws_msg = ws_res.map_err(|e| {
                            PartnerError::Channel(format!("DingTalk Stream read error: {e}"))
                        })?;
                        match ws_msg {
                            WsMessage::Text(txt) => {
                                let frame: Value = match serde_json::from_str(&txt) {
                                    Ok(v) => v,
                                    Err(_) => continue,
                                };
                                ctx.touch_event();
                                let frame_type = frame.get("type").and_then(Value::as_str).unwrap_or("");
                                let topic = frame.pointer("/headers/topic").and_then(Value::as_str).unwrap_or("");
                                let message_id = frame.pointer("/headers/messageId").and_then(Value::as_str).unwrap_or("");

                                match (frame_type, topic) {
                                    ("SYSTEM", "ping") => {
                                        let data_str = frame
                                            .get("data")
                                            .and_then(Value::as_str)
                                            .unwrap_or("{}");
                                        let pong = json!({
                                            "code": 200,
                                            "headers": {
                                                "contentType": "application/json",
                                                "messageId": message_id,
                                            },
                                            "message": "OK",
                                            "data": data_str,
                                        });
                                        write
                                            .send(WsMessage::Text(pong.to_string().into()))
                                            .await
                                            .map_err(|e| PartnerError::Channel(format!("DingTalk pong error: {e}")))?;
                                    }
                                    ("SYSTEM", "disconnect") => {
                                        return Err(PartnerError::Channel("DingTalk server requested disconnect".into()));
                                    }
                                    ("CALLBACK", _) => {
                                        // Acknowledge callback immediately before running LLM turn.
                                        let ack = json!({
                                            "code": 200,
                                            "headers": {
                                                "contentType": "application/json",
                                                "messageId": message_id,
                                            },
                                            "message": "OK",
                                            "data": "{\"status\":\"SUCCESS\",\"message\":\"ok\"}",
                                        });
                                        write
                                            .send(WsMessage::Text(ack.to_string().into()))
                                            .await
                                            .map_err(|e| PartnerError::Channel(format!("DingTalk callback ACK error: {e}")))?;

                                        let parsed_data = match frame.get("data") {
                                            Some(Value::String(s)) => {
                                                serde_json::from_str::<Value>(s).unwrap_or(Value::Null)
                                            }
                                            Some(v) => v.clone(),
                                            None => Value::Null,
                                        };
                                        if let Some(inbound) =
                                            self.parse_chatbot_data(&parsed_data, &ctx.partner_id)
                                            && ctx.inbound_tx.send(inbound).await.is_err()
                                        {
                                            return Ok(());
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            WsMessage::Ping(p) => {
                                let _ = write.send(WsMessage::Pong(p)).await;
                            }
                            WsMessage::Close(_) => {
                                return Err(PartnerError::Channel("DingTalk Stream closed by server".into()));
                            }
                            _ => {}
                        }
                    }
                }
            }
        })
    }

    fn handle_webhook(
        &self,
        headers: &HashMap<String, String>,
        _query: &HashMap<String, String>,
        body: &[u8],
    ) -> BoxFuture<'_, Result<WebhookOutcome, PartnerError>> {
        let headers = headers.clone();
        let body = body.to_vec();
        Box::pin(async move {
            if !self.webhook_secret.is_empty() {
                let ts_str = find_header_ci(&headers, "timestamp").unwrap_or("");
                let provided = find_header_ci(&headers, "sign").unwrap_or("");
                let ts: i64 = ts_str.parse().map_err(|_| {
                    PartnerError::Channel("Missing or invalid DingTalk timestamp header".into())
                })?;
                let expected = DomesticImClient::dingtalk_compute_sign(ts, &self.webhook_secret)?;
                if !constant_time_eq(expected.as_bytes(), provided.trim().as_bytes()) {
                    return Err(PartnerError::Channel(
                        "Invalid DingTalk HMAC signature".into(),
                    ));
                }
            }
            let payload: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
            match self.parse_chatbot_data(&payload, &self.partner_id) {
                Some(msg) => Ok(WebhookOutcome::Message(Box::new(msg))),
                None => Ok(WebhookOutcome::Ignored),
            }
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            let text = message.content.as_text();

            // 1. Prefer sessionWebhook cached from the latest Stream/Callback turn.
            if let Some(session_url) = self.lookup_session_webhook(&message.conversation_id) {
                let resp = self
                    .http
                    .post(&session_url)
                    .json(&json!({
                        "msgtype": "markdown",
                        "markdown": {
                            "title": "DeepTutor",
                            "text": text,
                        }
                    }))
                    .send()
                    .await?;
                if resp.status().is_success() {
                    return Ok(MessageReceipt {
                        channel_id: "dingtalk".to_string(),
                        conversation_id: message.conversation_id,
                        message_id: String::new(),
                        sent_at: now_unix_secs(),
                    });
                }
            }

            // 2. DingTalk OpenAPI v1.0 batchSend / groupMessages/send.
            if !self.client_id.is_empty() && !self.client_secret.is_empty() {
                let token = self.get_access_token().await?;
                let msg_param = json!({
                    "title": "DeepTutor",
                    "text": text,
                })
                .to_string();
                let (url, payload) =
                    if let Some(group_id) = message.conversation_id.strip_prefix("group:") {
                        (
                            format!("{}/v1.0/robot/groupMessages/send", self.api_base),
                            json!({
                                "robotCode": self.client_id,
                                "openConversationId": group_id,
                                "msgKey": "sampleMarkdown",
                                "msgParam": msg_param,
                            }),
                        )
                    } else {
                        (
                            format!("{}/v1.0/robot/oToMessages/batchSend", self.api_base),
                            json!({
                                "robotCode": self.client_id,
                                "userIds": [message.conversation_id],
                                "msgKey": "sampleMarkdown",
                                "msgParam": msg_param,
                            }),
                        )
                    };
                let resp = self
                    .http
                    .post(&url)
                    .header("x-acs-dingtalk-access-token", &token)
                    .json(&payload)
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    return Err(PartnerError::Channel(format!(
                        "DingTalk OpenAPI send HTTP {}",
                        resp.status()
                    )));
                }
                let val: Value = resp.json().await.unwrap_or(json!({}));
                if let Some(errcode) = val.get("errcode").and_then(Value::as_i64)
                    && errcode != 0
                {
                    return Err(PartnerError::Channel(format!(
                        "DingTalk OpenAPI send error: {val}"
                    )));
                }
                let mid = val
                    .get("processQueryKey")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                return Ok(MessageReceipt {
                    channel_id: "dingtalk".to_string(),
                    conversation_id: message.conversation_id,
                    message_id: mid,
                    sent_at: now_unix_secs(),
                });
            }

            // 3. Fallback to Custom Robot Webhook URL.
            if !self.webhook_url.is_empty() {
                let client = DomesticImClient::new()?;
                let sec = (!self.webhook_secret.is_empty()).then_some(self.webhook_secret.as_str());
                let receipt = client
                    .dingtalk_send_webhook(&self.webhook_url, sec, &text)
                    .await?;
                return Ok(MessageReceipt {
                    channel_id: "dingtalk".to_string(),
                    conversation_id: message.conversation_id,
                    message_id: receipt.external_message_id,
                    sent_at: now_unix_secs(),
                });
            }

            Err(PartnerError::Channel(
                "DingTalk adapter has no credentials or webhook_url configured".into(),
            ))
        })
    }
}

fn find_header_ci<'a>(headers: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v.as_str())
}

pub struct DingTalkAdapterFactory;

impl AdapterFactory for DingTalkAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "dingtalk"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(DingTalkAdapter::from_config(config)?))
    }
}
