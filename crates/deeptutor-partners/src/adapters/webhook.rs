//! Generic inbound/outbound `WebhookAdapter` (`Phase 1`).
//!
//! Verifies optional `x-webhook-signature` / `x-signature` (`sha256(secret + ":" + raw_body)`),
//! normalizes generic JSON payloads into `InboundMessage`, and optionally POSTs replies to
//! `outbound_url`.

use std::collections::HashMap;
use std::sync::Arc;

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::PartnerError;
use crate::adapter::{AdapterFactory, BoxFuture, ChannelAdapter, WebhookOutcome};
use crate::channels::{ChannelClient, constant_time_eq};
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

/// Constant-time verification of DeepTutor generic webhook signatures:
/// `hex(sha256(secret + ":" + body))` with optional `sha256=` prefix.
pub fn verify_webhook_hmac_hex(secret: &str, body: &[u8], provided: &str) -> bool {
    let clean = provided
        .trim()
        .strip_prefix("sha256=")
        .unwrap_or(provided.trim())
        .to_ascii_lowercase();
    let mut h = Sha256::new();
    h.update(secret.as_bytes());
    h.update(b":");
    h.update(body);
    let expected: String = h.finalize().iter().map(|b| format!("{b:02x}")).collect();
    constant_time_eq(expected.as_bytes(), clean.as_bytes())
}

pub struct WebhookAdapter {
    channel_name: String,
    partner_id: String,
    account_id: String,
    secret: String,
    outbound_url: String,
    client: ChannelClient,
}

impl WebhookAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let secret = {
            let s = config.str_field("secret");
            if s.is_empty() {
                config.str_field("webhook_secret")
            } else {
                s
            }
        };
        let channel_name = if config.channel_type.trim().is_empty() {
            "webhook".to_string()
        } else {
            config.channel_type.trim().to_ascii_lowercase()
        };
        Ok(Self {
            channel_name,
            partner_id: config.partner_id.clone(),
            account_id: config.account_id.clone(),
            secret,
            outbound_url: config.str_field("outbound_url"),
            client: ChannelClient::new()?,
        })
    }

    pub fn outbound_url(&self) -> &str {
        &self.outbound_url
    }
}

impl ChannelAdapter for WebhookAdapter {
    fn channel_type(&self) -> &'static str {
        "webhook"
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
            rich_text: false,
            edit_message: false,
            reply_message: false,
            streaming: false,
            group_chat: true,
            max_text_len: 16_384,
            stream_edit_interval_ms: 1_000,
        }
    }

    fn is_long_lived(&self) -> bool {
        false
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
            if !self.secret.is_empty() {
                let sig = find_header_ci(&headers, "x-webhook-signature")
                    .or_else(|| find_header_ci(&headers, "x-signature"))
                    .unwrap_or("");
                if !verify_webhook_hmac_hex(&self.secret, &body, sig) {
                    return Err(PartnerError::Channel(
                        "Invalid webhook HMAC signature".to_string(),
                    ));
                }
            }

            let payload: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
            let text = payload
                .get("text")
                .or_else(|| payload.pointer("/text/content"))
                .or_else(|| payload.get("content"))
                .or_else(|| payload.get("message"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if text.is_empty() {
                return Ok(WebhookOutcome::Ignored);
            }

            let conversation_id = payload
                .get("chat_id")
                .or_else(|| payload.get("conversationId"))
                .or_else(|| payload.get("conversation_id"))
                .or_else(|| payload.get("sender_id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("default")
                .to_string();

            let sender_id = payload
                .get("sender_id")
                .or_else(|| payload.get("user_id"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| conversation_id.clone());

            let message_id = payload
                .get("message_id")
                .or_else(|| payload.get("event_id"))
                .or_else(|| payload.get("id"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();

            let thread_id = payload
                .get("thread_id")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);

            let is_group = payload
                .get("is_group")
                .and_then(Value::as_bool)
                .unwrap_or(false);

            Ok(WebhookOutcome::Message(Box::new(InboundMessage {
                channel_id: self.channel_name.clone(),
                account_id: self.account_id.clone(),
                partner_id: self.partner_id.clone(),
                sender_id,
                conversation_id,
                thread_id,
                message_id,
                content: MessageContent::text(text),
                timestamp: now_unix_secs(),
                is_group,
                metadata: sanitize_metadata(payload),
            })))
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            if !self.outbound_url.is_empty() {
                let mut payload = json!({
                    "partner_id": self.partner_id,
                    "channel": self.channel_name,
                    "chat_id": message.conversation_id,
                    "text": message.content.as_text(),
                });
                if let Some(turn_id) = message.metadata.get("turn_id").and_then(Value::as_str) {
                    payload["turn_id"] = json!(turn_id);
                }
                self.client
                    .webhook_send_message(&self.outbound_url, &payload)
                    .await?;
            }
            Ok(MessageReceipt {
                channel_id: self.channel_name.clone(),
                conversation_id: message.conversation_id,
                message_id: String::new(),
                sent_at: now_unix_secs(),
            })
        })
    }
}

fn find_header_ci<'a>(headers: &'a HashMap<String, String>, key: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v.as_str())
}

pub struct WebhookAdapterFactory;

impl AdapterFactory for WebhookAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "webhook"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(WebhookAdapter::from_config(config)?))
    }
}
