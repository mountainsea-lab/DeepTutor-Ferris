//! Native Rust `SlackAdapter` (`Phase 3.2`):
//! - Socket Mode WebSocket (`apps.connections.open` + immediate `envelope_id` ACK + thread scoping)
//! - Events API HTTP Webhook (`v0=<hmac-sha256>` verification + `url_verification` challenge)
//! - Web API outbound `chat.postMessage` (with `thread_ts`) and `chat.update` streaming edits

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter, WebhookOutcome};
use crate::channels::{ChannelClient, SlackEventOutcome};
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

pub const SLACK_API_BASE: &str = "https://slack.com/api";

pub struct SlackAdapter {
    partner_id: String,
    account_id: String,
    bot_token: String,
    app_token: String,
    signing_secret: String,
    api_base: String,
    ws_url_override: String,
    reply_in_thread: bool,
    group_policy: String,
    http: reqwest::Client,
    bot_user_id: Arc<Mutex<Option<String>>>,
}

impl SlackAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let api_base = {
            let custom = config.str_field("api_base");
            if custom.is_empty() {
                SLACK_API_BASE.to_string()
            } else {
                custom.trim_end_matches('/').to_string()
            }
        };
        let reply_in_thread = config
            .raw
            .get("reply_in_thread")
            .and_then(Value::as_bool)
            .unwrap_or(true);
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
            partner_id: config.partner_id.clone(),
            account_id: config.account_id.clone(),
            bot_token: config.str_field("bot_token"),
            app_token: config.str_field("app_token"),
            signing_secret: config.str_field("signing_secret"),
            api_base,
            ws_url_override: config.str_field("ws_url"),
            reply_in_thread,
            group_policy,
            http,
            bot_user_id: Arc::new(Mutex::new(None)),
        })
    }

    async fn resolve_bot_user_id(&self) {
        let url = format!("{}/auth.test", self.api_base);
        if let Ok(resp) = self
            .http
            .post(&url)
            .bearer_auth(&self.bot_token)
            .send()
            .await
            && let Ok(val) = resp.json::<Value>().await
            && val.get("ok").and_then(Value::as_bool) == Some(true)
            && let Some(uid) = val.get("user_id").and_then(Value::as_str)
        {
            *self.bot_user_id.lock().unwrap_or_else(|e| e.into_inner()) = Some(uid.to_string());
        }
    }

    async fn open_socket_mode_url(&self) -> Result<String, PartnerError> {
        if !self.ws_url_override.is_empty() {
            return Ok(self.ws_url_override.clone());
        }
        let url = format!("{}/apps.connections.open", self.api_base);
        let val: Value = self
            .http
            .post(&url)
            .bearer_auth(&self.app_token)
            .send()
            .await?
            .json()
            .await?;
        if val.get("ok").and_then(Value::as_bool) != Some(true) {
            return Err(PartnerError::Channel(format!(
                "Slack apps.connections.open failed: {val}"
            )));
        }
        val.get("url")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .ok_or_else(|| PartnerError::Channel(format!("Slack socket URL missing: {val}")))
    }

    fn parse_events_api_payload(
        &self,
        payload: &Value,
        partner_id: &str,
    ) -> Option<InboundMessage> {
        let ev = payload.get("event")?;
        let ev_type = ev.get("type").and_then(Value::as_str).unwrap_or("");
        if ev_type != "message" && ev_type != "app_mention" {
            return None;
        }
        if ev.get("subtype").is_some() || ev.get("bot_id").is_some() {
            return None;
        }
        let sender_id = ev
            .get("user")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let channel_id = ev
            .get("channel")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if sender_id.is_empty() || channel_id.is_empty() {
            return None;
        }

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

        let raw_text = ev.get("text").and_then(Value::as_str).unwrap_or("");
        // Deduplicate Slack double-dispatch (message + app_mention): prefer app_mention.
        if ev_type == "message"
            && let Some(ref bid) = bot_id
            && raw_text.contains(&format!("<@{bid}>"))
        {
            return None;
        }

        let channel_type = ev.get("channel_type").and_then(Value::as_str).unwrap_or("");
        let is_group = channel_type != "im";
        if is_group && self.group_policy == "mention" && ev_type != "app_mention" {
            let mentioned = bot_id
                .as_ref()
                .is_some_and(|bid| raw_text.contains(&format!("<@{bid}>")));
            if !mentioned {
                return None;
            }
        }

        let mut text = raw_text.to_string();
        if let Some(ref bid) = bot_id {
            text = text.replace(&format!("<@{bid}>"), "");
        }
        let text = text.trim().to_string();
        if text.is_empty() {
            return None;
        }

        let ts = ev
            .get("ts")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let thread_ts = ev
            .get("thread_ts")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                if self.reply_in_thread && is_group && !ts.is_empty() {
                    Some(ts.clone())
                } else {
                    None
                }
            });

        Some(InboundMessage {
            channel_id: "slack".to_string(),
            account_id: self.account_id.clone(),
            partner_id: partner_id.to_string(),
            sender_id,
            conversation_id: channel_id,
            thread_id: if is_group { thread_ts } else { None },
            message_id: ts,
            content: MessageContent::text(text),
            timestamp: now_unix_secs(),
            is_group,
            metadata: sanitize_metadata(json!({
                "event_type": ev_type,
                "channel_type": channel_type,
            })),
        })
    }
}

impl ChannelAdapter for SlackAdapter {
    fn channel_type(&self) -> &'static str {
        "slack"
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
            max_text_len: 4000,
            stream_edit_interval_ms: 800,
        }
    }

    fn is_long_lived(&self) -> bool {
        (!self.bot_token.is_empty() && !self.app_token.is_empty())
            || !self.ws_url_override.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if !self.is_long_lived() {
                return Ok(());
            }
            if !self.bot_token.is_empty() {
                self.resolve_bot_user_id().await;
            }
            let ws_url = self.open_socket_mode_url().await?;
            let (ws_stream, _) = tokio_tungstenite::connect_async(&ws_url)
                .await
                .map_err(|e| PartnerError::Channel(format!("Slack Socket Mode WS error: {e}")))?;

            let (mut write, mut read) = ws_stream.split();
            ctx.mark_connected();

            loop {
                tokio::select! {
                    () = ctx.cancel.cancelled() => {
                        let _ = write.send(WsMessage::Close(None)).await;
                        return Ok(());
                    }
                    maybe_msg = read.next() => {
                        let Some(ws_res) = maybe_msg else {
                            return Err(PartnerError::Channel("Slack Socket Mode WS closed".into()));
                        };
                        let ws_msg = ws_res.map_err(|e| {
                            PartnerError::Channel(format!("Slack Socket Mode read error: {e}"))
                        })?;
                        match ws_msg {
                            WsMessage::Text(txt) => {
                                let frame: Value = match serde_json::from_str(&txt) {
                                    Ok(v) => v,
                                    Err(_) => continue,
                                };
                                ctx.touch_event();
                                let ftype = frame.get("type").and_then(Value::as_str).unwrap_or("");
                                if let Some(env_id) = frame
                                    .get("envelope_id")
                                    .and_then(Value::as_str)
                                    .filter(|s| !s.is_empty())
                                {
                                    let ack = json!({ "envelope_id": env_id });
                                    write
                                        .send(WsMessage::Text(ack.to_string().into()))
                                        .await
                                        .map_err(|e| PartnerError::Channel(format!("Slack ACK failed: {e}")))?;
                                }
                                match ftype {
                                    "hello" => ctx.mark_connected(),
                                    "disconnect" => {
                                        return Err(PartnerError::Channel("Slack Socket Mode requested disconnect".into()));
                                    }
                                    "events_api" => {
                                        if let Some(payload) = frame.get("payload")
                                            && let Some(inbound) = self.parse_events_api_payload(payload, &ctx.partner_id)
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
                                return Err(PartnerError::Channel("Slack Socket Mode closed by server".into()));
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
            if !self.signing_secret.is_empty() {
                let ts = find_header_ci(&headers, "x-slack-request-timestamp").unwrap_or("");
                let sig = find_header_ci(&headers, "x-slack-signature").unwrap_or("");
                if !ChannelClient::slack_verify_signature(&self.signing_secret, ts, &body, sig) {
                    return Err(PartnerError::Channel("Invalid Slack HMAC signature".into()));
                }
            }
            let payload: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
            match ChannelClient::slack_parse_event(&payload) {
                SlackEventOutcome::UrlVerification { challenge } => {
                    Ok(WebhookOutcome::Challenge(json!({ "challenge": challenge })))
                }
                SlackEventOutcome::Message(msg) => {
                    Ok(WebhookOutcome::Message(Box::new(InboundMessage {
                        channel_id: "slack".to_string(),
                        account_id: self.account_id.clone(),
                        partner_id: self.partner_id.clone(),
                        sender_id: msg.sender_id,
                        conversation_id: msg.chat_id,
                        thread_id: None,
                        message_id: msg.message_id,
                        content: MessageContent::text(msg.text),
                        timestamp: now_unix_secs(),
                        is_group: false,
                        metadata: json!({}),
                    })))
                }
                SlackEventOutcome::Ignored => Ok(WebhookOutcome::Ignored),
            }
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            let url = format!("{}/chat.postMessage", self.api_base);
            let mut body = json!({
                "channel": message.conversation_id,
                "text": message.content.as_text(),
            });
            if let Some(ref thread_ts) = message.thread_id
                && !thread_ts.trim().is_empty()
            {
                body["thread_ts"] = json!(thread_ts);
            }
            let val: Value = self
                .http
                .post(&url)
                .bearer_auth(&self.bot_token)
                .json(&body)
                .send()
                .await?
                .json()
                .await?;
            if val.get("ok").and_then(Value::as_bool) != Some(true) {
                return Err(PartnerError::Channel(format!(
                    "Slack chat.postMessage failed: {val}"
                )));
            }
            let ts = val
                .get("ts")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            Ok(MessageReceipt {
                channel_id: "slack".to_string(),
                conversation_id: message.conversation_id,
                message_id: ts,
                sent_at: now_unix_secs(),
            })
        })
    }

    fn edit_message(
        &self,
        receipt: &MessageReceipt,
        new_text: &str,
    ) -> BoxFuture<'_, Result<(), PartnerError>> {
        let url = format!("{}/chat.update", self.api_base);
        let body = json!({
            "channel": receipt.conversation_id,
            "ts": receipt.message_id,
            "text": new_text,
        });
        Box::pin(async move {
            let val: Value = self
                .http
                .post(&url)
                .bearer_auth(&self.bot_token)
                .json(&body)
                .send()
                .await?
                .json()
                .await?;
            if val.get("ok").and_then(Value::as_bool) != Some(true) {
                return Err(PartnerError::Channel(format!(
                    "Slack chat.update failed: {val}"
                )));
            }
            Ok(())
        })
    }
}

fn find_header_ci<'a>(headers: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v.as_str())
}

pub struct SlackAdapterFactory;

impl AdapterFactory for SlackAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "slack"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(SlackAdapter::from_config(config)?))
    }
}
