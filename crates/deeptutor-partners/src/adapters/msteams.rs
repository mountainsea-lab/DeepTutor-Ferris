//! Native Rust `MsTeamsAdapter` (`Phase 3.6`):
//! - Microsoft Bot Framework Activity webhook intake (`/api/partners/{id}/webhook/msteams`)
//! - Automatic `ConversationRef` caching + OAuth2 Client Credentials (`botframework.com/.default`)
//! - Bot Framework `/v3/conversations/{id}/activities` reply delivery + Incoming Webhook fallback

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::sync::Mutex as AsyncMutex;

use crate::PartnerError;
use crate::adapter::{AdapterFactory, BoxFuture, ChannelAdapter, WebhookOutcome};
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

#[derive(Debug, Clone)]
struct ConversationRef {
    service_url: String,
    conversation_id: String,
    activity_id: Option<String>,
}

pub struct MsTeamsAdapter {
    partner_id: String,
    account_id: String,
    app_id: String,
    app_password: String,
    tenant_id: String,
    token_url_override: String,
    webhook_url: String,
    http: reqwest::Client,
    token_cache: Arc<AsyncMutex<Option<(String, Instant)>>>,
    conv_refs: Arc<Mutex<HashMap<String, ConversationRef>>>,
}

impl MsTeamsAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let tenant_id = {
            let t = config.str_field("tenant_id");
            if t.is_empty() {
                "botframework.com".to_string()
            } else {
                t
            }
        };
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            partner_id: config.partner_id.clone(),
            account_id: config.account_id.clone(),
            app_id: config.str_field("app_id"),
            app_password: config.str_field("app_password"),
            tenant_id,
            token_url_override: config.str_field("token_url"),
            webhook_url: config.str_field("webhook_url"),
            http,
            token_cache: Arc::new(AsyncMutex::new(None)),
            conv_refs: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    async fn get_botframework_token(&self) -> Result<String, PartnerError> {
        {
            let guard = self.token_cache.lock().await;
            if let Some((tok, exp)) = guard.as_ref()
                && Instant::now() < *exp
            {
                return Ok(tok.clone());
            }
        }
        let token_url = if !self.token_url_override.is_empty() {
            self.token_url_override.clone()
        } else {
            format!(
                "https://login.microsoftonline.com/{}/oauth2/v2.0/token",
                self.tenant_id
            )
        };
        let resp = self
            .http
            .post(&token_url)
            .form(&[
                ("grant_type", "client_credentials"),
                ("client_id", self.app_id.as_str()),
                ("client_secret", self.app_password.as_str()),
                ("scope", "https://api.botframework.com/.default"),
            ])
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "MS Teams OAuth token HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        let token = val
            .get("access_token")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| PartnerError::Channel(format!("MS Teams missing access_token: {val}")))?
            .to_string();
        let expires_in = val
            .get("expires_in")
            .and_then(Value::as_u64)
            .unwrap_or(3600)
            .saturating_sub(120)
            .max(60);
        *self.token_cache.lock().await = Some((
            token.clone(),
            Instant::now() + Duration::from_secs(expires_in),
        ));
        Ok(token)
    }

    fn strip_at_tags(raw: &str) -> String {
        let mut out = String::with_capacity(raw.len());
        let mut rest = raw;
        while let Some(start) = rest.find("<at>") {
            out.push_str(&rest[..start]);
            if let Some(end) = rest[start..].find("</at>") {
                rest = &rest[start + end + "</at>".len()..];
            } else {
                rest = &rest[start + "<at>".len()..];
            }
        }
        out.push_str(rest);
        out.trim().to_string()
    }
}

impl ChannelAdapter for MsTeamsAdapter {
    fn channel_type(&self) -> &'static str {
        "msteams"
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
            rich_text: true,
            edit_message: false,
            reply_message: true,
            streaming: false,
            group_chat: true,
            max_text_len: 12_000,
            stream_edit_interval_ms: 1_000,
        }
    }

    fn is_long_lived(&self) -> bool {
        false
    }

    fn handle_webhook(
        &self,
        _headers: &HashMap<String, String>,
        _query: &HashMap<String, String>,
        body: &[u8],
    ) -> BoxFuture<'_, Result<WebhookOutcome, PartnerError>> {
        let body = body.to_vec();
        Box::pin(async move {
            let activity: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
            if activity.get("type").and_then(Value::as_str) != Some("message") {
                return Ok(WebhookOutcome::Ignored);
            }
            let raw_text = activity.get("text").and_then(Value::as_str).unwrap_or("");
            let text = Self::strip_at_tags(raw_text);
            if text.is_empty() {
                return Ok(WebhookOutcome::Ignored);
            }

            let sender_id = activity
                .pointer("/from/aadObjectId")
                .or_else(|| activity.pointer("/from/id"))
                .and_then(Value::as_str)
                .unwrap_or("unknown")
                .to_string();
            let conversation_id = activity
                .pointer("/conversation/id")
                .and_then(Value::as_str)
                .unwrap_or(&sender_id)
                .to_string();
            let activity_id = activity
                .get("id")
                .and_then(Value::as_str)
                .map(str::to_string);
            let service_url = activity
                .get("serviceUrl")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim_end_matches('/')
                .to_string();
            let conv_type = activity
                .pointer("/conversation/conversationType")
                .and_then(Value::as_str)
                .unwrap_or("personal");

            if !service_url.is_empty() {
                let mut refs = self.conv_refs.lock().unwrap_or_else(|e| e.into_inner());
                if refs.len() > 2048 {
                    refs.clear();
                }
                refs.insert(
                    conversation_id.clone(),
                    ConversationRef {
                        service_url: service_url.clone(),
                        conversation_id: conversation_id.clone(),
                        activity_id: activity_id.clone(),
                    },
                );
            }

            Ok(WebhookOutcome::Message(Box::new(InboundMessage {
                channel_id: "msteams".to_string(),
                account_id: self.account_id.clone(),
                partner_id: self.partner_id.clone(),
                sender_id,
                conversation_id,
                thread_id: None,
                message_id: activity_id.unwrap_or_default(),
                content: MessageContent::text(text),
                timestamp: now_unix_secs(),
                is_group: conv_type != "personal",
                metadata: sanitize_metadata(json!({
                    "service_url": service_url,
                    "conversation_type": conv_type,
                })),
            })))
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            let text = message.content.as_text();

            // 1. Bot Framework REST reply if ConversationRef & app credentials exist.
            let conv_ref = self
                .conv_refs
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&message.conversation_id)
                .cloned();
            if let Some(cref) = conv_ref
                && !self.app_id.is_empty()
                && !self.app_password.is_empty()
            {
                let token = self.get_botframework_token().await?;
                let url = format!(
                    "{}/v3/conversations/{}/activities",
                    cref.service_url, cref.conversation_id
                );
                let mut payload = json!({
                    "type": "message",
                    "text": text,
                });
                if let Some(reply_id) = message.reply_to.as_deref().or(cref.activity_id.as_deref())
                    && !reply_id.is_empty()
                {
                    payload["replyToId"] = json!(reply_id);
                }
                let resp = self
                    .http
                    .post(&url)
                    .bearer_auth(&token)
                    .json(&payload)
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    return Err(PartnerError::Channel(format!(
                        "MS Teams activity send HTTP {}",
                        resp.status()
                    )));
                }
                let val: Value = resp.json().await.unwrap_or(json!({}));
                let id = val
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                return Ok(MessageReceipt {
                    channel_id: "msteams".to_string(),
                    conversation_id: message.conversation_id,
                    message_id: id,
                    sent_at: now_unix_secs(),
                });
            }

            // 2. Incoming Webhook URL fallback.
            if !self.webhook_url.is_empty() {
                let resp = self
                    .http
                    .post(&self.webhook_url)
                    .json(&json!({ "text": text }))
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    return Err(PartnerError::Channel(format!(
                        "MS Teams webhook HTTP {}",
                        resp.status()
                    )));
                }
                return Ok(MessageReceipt {
                    channel_id: "msteams".to_string(),
                    conversation_id: message.conversation_id,
                    message_id: String::new(),
                    sent_at: now_unix_secs(),
                });
            }

            Err(PartnerError::Channel(
                "MS Teams has neither cached Bot Framework ConversationRef nor webhook_url".into(),
            ))
        })
    }
}

pub struct MsTeamsAdapterFactory;

impl AdapterFactory for MsTeamsAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "msteams"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(MsTeamsAdapter::from_config(config)?))
    }
}
