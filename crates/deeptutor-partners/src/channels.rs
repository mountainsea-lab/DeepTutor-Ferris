//! Native Rust `M-11` International & Community IM Channel adapters & JSON-Schema catalog.
//!
//! Covers all 10 international/community channels:
//! `telegram`, `discord`, `slack`, `zulip`, `mattermost`, `msteams`, `whatsapp`, `email`, `irc`, `webhook`.
//! Provides real HTTP/REST/Webhook clients & inbound event parsers + signature verification for
//! Telegram Bot API, Discord REST/Interactions, Slack Web API + Events API (HMAC-SHA256),
//! Zulip REST API, Mattermost API v4, and generic Webhooks.

use std::time::Duration;

use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::Sha256;

use crate::PartnerError;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InboundMessage {
    pub channel: String,
    pub sender_id: String,
    pub chat_id: String,
    pub text: String,
    pub message_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboundReceipt {
    pub channel: String,
    pub ok: bool,
    pub external_message_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BotIdentity {
    pub channel: String,
    pub id: String,
    pub username: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SlackEventOutcome {
    UrlVerification { challenge: String },
    Message(InboundMessage),
    Ignored,
}

/// Build the Python-compatible `GET /api/partners/channels/schema` payload for all 10
/// native Rust `M-11` international & community channels.
pub fn all_channel_schemas() -> Map<String, Value> {
    let specs: &[(&str, &str, Value, &[&str], Value)] = &[
        (
            "telegram",
            "Telegram",
            json!({"enabled": false, "token": "", "allow_from": [], "proxy": ""}),
            &["token"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "token": {"type": "string", "title": "Bot Token"},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []},
                    "proxy": {"type": "string", "default": ""}
                }
            }),
        ),
        (
            "discord",
            "Discord",
            json!({"enabled": false, "token": "", "allow_from": [], "gateway_url": "wss://gateway.discord.gg/?v=10&encoding=json", "intents": 37377, "group_policy": "mention"}),
            &["token"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "token": {"type": "string", "title": "Bot Token"},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []},
                    "gateway_url": {"type": "string"},
                    "intents": {"type": "integer", "default": 37377},
                    "group_policy": {"type": "string", "enum": ["mention", "open"], "default": "mention"}
                }
            }),
        ),
        (
            "slack",
            "Slack",
            json!({"enabled": false, "bot_token": "", "app_token": "", "signing_secret": "", "reply_in_thread": true, "group_policy": "mention", "allow_from": []}),
            &["bot_token", "app_token", "signing_secret"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "bot_token": {"type": "string", "title": "Bot User OAuth Token"},
                    "app_token": {"type": "string", "title": "App-Level Token"},
                    "signing_secret": {"type": "string", "title": "Signing Secret"},
                    "reply_in_thread": {"type": "boolean", "default": true},
                    "group_policy": {"type": "string", "enum": ["mention", "open"], "default": "mention"},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "zulip",
            "Zulip",
            json!({"enabled": false, "site": "", "email": "", "api_key": "", "group_policy": "mention", "streams": [], "allow_from": []}),
            &["api_key"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "site": {"type": "string"},
                    "email": {"type": "string"},
                    "api_key": {"type": "string"},
                    "group_policy": {"type": "string", "enum": ["mention", "open"], "default": "mention"},
                    "streams": {"type": "array", "items": {"type": "string"}, "default": []},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "mattermost",
            "Mattermost",
            json!({"enabled": false, "server_url": "", "url": "", "bot_token": "", "token": "", "group_policy": "mention", "reply_in_thread": true, "allow_from": []}),
            &["bot_token", "token"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "server_url": {"type": "string", "title": "Server URL"},
                    "url": {"type": "string"},
                    "bot_token": {"type": "string", "title": "Bot Token"},
                    "token": {"type": "string"},
                    "group_policy": {"type": "string", "enum": ["mention", "open"], "default": "mention"},
                    "reply_in_thread": {"type": "boolean", "default": true},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "msteams",
            "Microsoft Teams",
            json!({"enabled": false, "app_id": "", "app_password": "", "tenant_id": "", "webhook_url": "", "allow_from": []}),
            &["app_password"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "app_id": {"type": "string"},
                    "app_password": {"type": "string"},
                    "tenant_id": {"type": "string"},
                    "webhook_url": {"type": "string"},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "whatsapp",
            "WhatsApp",
            json!({"enabled": false, "bridge_url": "", "bridge_token": "", "allow_from": []}),
            &["bridge_token"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "bridge_url": {"type": "string"},
                    "bridge_token": {"type": "string"},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "email",
            "Email (IMAP/SMTP)",
            json!({"enabled": false, "consent_granted": false, "imap_host": "", "imap_port": 993, "imap_use_ssl": true, "imap_user": "", "imap_password": "", "smtp_host": "", "smtp_port": 587, "smtp_use_tls": true, "smtp_use_ssl": false, "smtp_user": "", "smtp_password": "", "from_address": "", "poll_interval_seconds": 30, "allow_from": []}),
            &["imap_password", "smtp_password"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "consent_granted": {"type": "boolean", "default": false},
                    "imap_host": {"type": "string"},
                    "imap_port": {"type": "integer", "default": 993},
                    "imap_use_ssl": {"type": "boolean", "default": true},
                    "imap_user": {"type": "string"},
                    "imap_password": {"type": "string"},
                    "smtp_host": {"type": "string"},
                    "smtp_port": {"type": "integer", "default": 587},
                    "smtp_use_tls": {"type": "boolean", "default": true},
                    "smtp_use_ssl": {"type": "boolean", "default": false},
                    "smtp_user": {"type": "string"},
                    "smtp_password": {"type": "string"},
                    "from_address": {"type": "string"},
                    "poll_interval_seconds": {"type": "integer", "default": 30},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "napcat",
            "QQ (NapCat / OneBot v11)",
            json!({"enabled": false, "ws_url": "ws://127.0.0.1:3001", "access_token": "", "group_policy": "mention", "allow_from": []}),
            &["access_token"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "ws_url": {"type": "string", "title": "OneBot v11 WebSocket URL"},
                    "access_token": {"type": "string", "title": "Access Token"},
                    "group_policy": {"type": "string", "enum": ["mention", "open"], "default": "mention"},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "irc",
            "IRC",
            json!({"enabled": false, "server": "", "port": 6697, "tls": true, "nick": "deeptutor", "password": "", "channels": []}),
            &["password"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "server": {"type": "string"},
                    "port": {"type": "integer", "default": 6697},
                    "tls": {"type": "boolean", "default": true},
                    "nick": {"type": "string"},
                    "password": {"type": "string"},
                    "channels": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "webhook",
            "Generic Webhook",
            json!({"enabled": false, "outbound_url": "", "secret": ""}),
            &["secret"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "outbound_url": {"type": "string"},
                    "secret": {"type": "string"}
                }
            }),
        ),
    ];

    let mut out = Map::new();
    for (name, display_name, default_cfg, secrets, schema) in specs {
        out.insert(
            (*name).to_string(),
            json!({
                "name": name,
                "display_name": display_name,
                "available": true,
                "native_rust": true,
                "default_config": default_cfg,
                "secret_fields": secrets,
                "json_schema": schema,
            }),
        );
    }
    for (k, v) in crate::domestic::domestic_channel_schemas() {
        out.insert(k, v);
    }
    out.insert("matrix".to_string(), crate::matrix::matrix_channel_schema());
    out
}

/// Async HTTP protocol client for M-11 International & Community IM channels.
#[derive(Debug, Clone)]
pub struct ChannelClient {
    http: reqwest::Client,
}

impl ChannelClient {
    pub fn new() -> Result<Self, PartnerError> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self { http })
    }

    // ── Telegram Bot API ─────────────────────────────────────────────────

    pub async fn telegram_get_me(
        &self,
        api_base: &str,
        bot_token: &str,
    ) -> Result<BotIdentity, PartnerError> {
        let base = api_base.trim_end_matches('/');
        let url = format!("{base}/bot{bot_token}/getMe");
        let resp: Value = self.http.get(&url).send().await?.json().await?;
        if resp.get("ok").and_then(Value::as_bool) != Some(true) {
            return Err(PartnerError::Channel(format!(
                "Telegram getMe failed: {resp}"
            )));
        }
        let res = &resp["result"];
        Ok(BotIdentity {
            channel: "telegram".to_string(),
            id: res["id"].to_string(),
            username: res
                .get("username")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        })
    }

    pub async fn telegram_send_message(
        &self,
        api_base: &str,
        bot_token: &str,
        chat_id: &str,
        text: &str,
    ) -> Result<OutboundReceipt, PartnerError> {
        self.telegram_send_message_with_reply(api_base, bot_token, chat_id, text, None)
            .await
    }

    pub async fn telegram_send_message_with_reply(
        &self,
        api_base: &str,
        bot_token: &str,
        chat_id: &str,
        text: &str,
        reply_to_message_id: Option<&str>,
    ) -> Result<OutboundReceipt, PartnerError> {
        let base = api_base.trim_end_matches('/');
        let url = format!("{base}/bot{bot_token}/sendMessage");
        let mut body = json!({ "chat_id": chat_id, "text": text });
        if let Some(reply_id) = reply_to_message_id
            && let Ok(mid) = reply_id.trim().parse::<i64>()
        {
            body["reply_to_message_id"] = json!(mid);
        }
        let resp: Value = self
            .http
            .post(&url)
            .json(&body)
            .send()
            .await?
            .json()
            .await?;
        if resp.get("ok").and_then(Value::as_bool) != Some(true) {
            return Err(PartnerError::Channel(format!(
                "Telegram sendMessage failed: {resp}"
            )));
        }
        Ok(OutboundReceipt {
            channel: "telegram".to_string(),
            ok: true,
            external_message_id: resp["result"]["message_id"].to_string(),
        })
    }

    pub async fn telegram_edit_message_text(
        &self,
        api_base: &str,
        bot_token: &str,
        chat_id: &str,
        message_id: &str,
        text: &str,
    ) -> Result<(), PartnerError> {
        let base = api_base.trim_end_matches('/');
        let url = format!("{base}/bot{bot_token}/editMessageText");
        let msg_id_val = message_id
            .trim()
            .parse::<i64>()
            .map(Value::from)
            .unwrap_or_else(|_| Value::String(message_id.to_string()));
        let resp: Value = self
            .http
            .post(&url)
            .json(&json!({
                "chat_id": chat_id,
                "message_id": msg_id_val,
                "text": text,
            }))
            .send()
            .await?
            .json()
            .await?;
        if resp.get("ok").and_then(Value::as_bool) != Some(true) {
            return Err(PartnerError::Channel(format!(
                "Telegram editMessageText failed: {resp}"
            )));
        }
        Ok(())
    }

    /// Long-poll Telegram `getUpdates`, returning `(updates, next_offset)`.
    pub async fn telegram_get_updates(
        &self,
        api_base: &str,
        bot_token: &str,
        offset: Option<i64>,
        timeout_secs: u64,
    ) -> Result<(Vec<(i64, InboundMessage)>, Option<i64>), PartnerError> {
        let base = api_base.trim_end_matches('/');
        let mut url = format!("{base}/bot{bot_token}/getUpdates?timeout={timeout_secs}");
        if let Some(off) = offset {
            url.push_str(&format!("&offset={off}"));
        }
        let resp: Value = self.http.get(&url).send().await?.json().await?;
        if resp.get("ok").and_then(Value::as_bool) != Some(true) {
            return Err(PartnerError::Channel(format!(
                "Telegram getUpdates failed: {resp}"
            )));
        }
        let mut out = Vec::new();
        let mut next_offset = offset;
        if let Some(arr) = resp.get("result").and_then(Value::as_array) {
            for upd in arr {
                let uid = upd.get("update_id").and_then(Value::as_i64).unwrap_or(0);
                if uid > 0 {
                    next_offset = Some(next_offset.map_or(uid + 1, |cur| cur.max(uid + 1)));
                }
                if let Some(msg) = Self::telegram_parse_update(upd) {
                    out.push((uid, msg));
                }
            }
        }
        Ok((out, next_offset))
    }

    pub fn telegram_parse_update(update: &Value) -> Option<InboundMessage> {
        let msg = update.get("message")?;
        let text = msg
            .get("text")
            .or_else(|| msg.get("caption"))
            .and_then(Value::as_str)?
            .trim();
        if text.is_empty() {
            return None;
        }
        let chat_id = msg.get("chat")?.get("id")?.to_string();
        let sender_id = msg
            .get("from")
            .and_then(|f| f.get("id"))
            .map(ToString::to_string)
            .unwrap_or_else(|| chat_id.clone());
        let message_id = msg
            .get("message_id")
            .map(ToString::to_string)
            .unwrap_or_default();
        Some(InboundMessage {
            channel: "telegram".to_string(),
            sender_id,
            chat_id,
            text: text.to_string(),
            message_id,
        })
    }

    // ── Discord REST API ─────────────────────────────────────────────────

    pub async fn discord_get_current_user(
        &self,
        api_base: &str,
        bot_token: &str,
    ) -> Result<BotIdentity, PartnerError> {
        let base = api_base.trim_end_matches('/');
        let url = format!("{base}/users/@me");
        let resp = self
            .http
            .get(&url)
            .header("Authorization", format!("Bot {bot_token}"))
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "Discord users/@me HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        Ok(BotIdentity {
            channel: "discord".to_string(),
            id: val
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            username: val
                .get("username")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        })
    }

    pub async fn discord_send_message(
        &self,
        api_base: &str,
        bot_token: &str,
        channel_id: &str,
        content: &str,
    ) -> Result<OutboundReceipt, PartnerError> {
        let base = api_base.trim_end_matches('/');
        let url = format!("{base}/channels/{channel_id}/messages");
        let resp = self
            .http
            .post(&url)
            .header("Authorization", format!("Bot {bot_token}"))
            .json(&json!({ "content": content }))
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "Discord send message HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        Ok(OutboundReceipt {
            channel: "discord".to_string(),
            ok: true,
            external_message_id: val
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        })
    }

    // ── Slack Web API & Events API ───────────────────────────────────────

    pub async fn slack_auth_test(
        &self,
        api_base: &str,
        bot_token: &str,
    ) -> Result<BotIdentity, PartnerError> {
        let base = api_base.trim_end_matches('/');
        let url = format!("{base}/auth.test");
        let val: Value = self
            .http
            .post(&url)
            .bearer_auth(bot_token)
            .send()
            .await?
            .json()
            .await?;
        if val.get("ok").and_then(Value::as_bool) != Some(true) {
            return Err(PartnerError::Channel(format!(
                "Slack auth.test failed: {val}"
            )));
        }
        Ok(BotIdentity {
            channel: "slack".to_string(),
            id: val
                .get("user_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            username: val
                .get("user")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        })
    }

    pub async fn slack_post_message(
        &self,
        api_base: &str,
        bot_token: &str,
        channel: &str,
        text: &str,
    ) -> Result<OutboundReceipt, PartnerError> {
        let base = api_base.trim_end_matches('/');
        let url = format!("{base}/chat.postMessage");
        let val: Value = self
            .http
            .post(&url)
            .bearer_auth(bot_token)
            .json(&json!({ "channel": channel, "text": text }))
            .send()
            .await?
            .json()
            .await?;
        if val.get("ok").and_then(Value::as_bool) != Some(true) {
            return Err(PartnerError::Channel(format!(
                "Slack chat.postMessage failed: {val}"
            )));
        }
        Ok(OutboundReceipt {
            channel: "slack".to_string(),
            ok: true,
            external_message_id: val
                .get("ts")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        })
    }

    /// Constant-time Slack Events API `v0=<hmac-sha256>` signature verification.
    pub fn slack_verify_signature(
        signing_secret: &str,
        timestamp: &str,
        raw_body: &[u8],
        signature_header: &str,
    ) -> bool {
        let Some(provided_hex) = signature_header.strip_prefix("v0=") else {
            return false;
        };
        let Ok(mut mac) = HmacSha256::new_from_slice(signing_secret.as_bytes()) else {
            return false;
        };
        mac.update(b"v0:");
        mac.update(timestamp.as_bytes());
        mac.update(b":");
        mac.update(raw_body);
        let expected = mac.finalize().into_bytes();
        let mut expected_hex = String::with_capacity(64);
        for b in expected {
            expected_hex.push_str(&format!("{b:02x}"));
        }
        constant_time_eq(expected_hex.as_bytes(), provided_hex.as_bytes())
    }

    pub fn slack_parse_event(payload: &Value) -> SlackEventOutcome {
        match payload.get("type").and_then(Value::as_str) {
            Some("url_verification") => {
                let challenge = payload
                    .get("challenge")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                SlackEventOutcome::UrlVerification { challenge }
            }
            Some("event_callback") => {
                let Some(ev) = payload.get("event") else {
                    return SlackEventOutcome::Ignored;
                };
                if ev.get("bot_id").is_some() {
                    return SlackEventOutcome::Ignored;
                }
                let text = ev.get("text").and_then(Value::as_str).unwrap_or("").trim();
                if text.is_empty() {
                    return SlackEventOutcome::Ignored;
                }
                SlackEventOutcome::Message(InboundMessage {
                    channel: "slack".to_string(),
                    sender_id: ev
                        .get("user")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    chat_id: ev
                        .get("channel")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                    text: text.to_string(),
                    message_id: ev
                        .get("ts")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .to_string(),
                })
            }
            _ => SlackEventOutcome::Ignored,
        }
    }

    // ── Zulip / Mattermost / Generic Webhook ─────────────────────────────

    pub async fn zulip_send_message(
        &self,
        site_url: &str,
        bot_email: &str,
        api_key: &str,
        stream: &str,
        topic: &str,
        content: &str,
    ) -> Result<OutboundReceipt, PartnerError> {
        let base = site_url.trim_end_matches('/');
        let url = format!("{base}/api/v1/messages");
        let resp = self
            .http
            .post(&url)
            .basic_auth(bot_email, Some(api_key))
            .form(&[
                ("type", "stream"),
                ("to", stream),
                ("topic", topic),
                ("content", content),
            ])
            .send()
            .await?;
        let val: Value = resp.json().await?;
        if val.get("result").and_then(Value::as_str) != Some("success") {
            return Err(PartnerError::Channel(format!("Zulip send failed: {val}")));
        }
        Ok(OutboundReceipt {
            channel: "zulip".to_string(),
            ok: true,
            external_message_id: val["id"].to_string(),
        })
    }

    pub async fn mattermost_send_message(
        &self,
        site_url: &str,
        token: &str,
        channel_id: &str,
        message: &str,
    ) -> Result<OutboundReceipt, PartnerError> {
        let base = site_url.trim_end_matches('/');
        let url = format!("{base}/api/v4/posts");
        let resp = self
            .http
            .post(&url)
            .bearer_auth(token)
            .json(&json!({ "channel_id": channel_id, "message": message }))
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "Mattermost post HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        Ok(OutboundReceipt {
            channel: "mattermost".to_string(),
            ok: true,
            external_message_id: val
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        })
    }

    pub async fn webhook_send_message(
        &self,
        webhook_url: &str,
        payload: &Value,
    ) -> Result<OutboundReceipt, PartnerError> {
        let resp = self.http.post(webhook_url).json(payload).send().await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "Webhook HTTP {}",
                resp.status()
            )));
        }
        Ok(OutboundReceipt {
            channel: "webhook".to_string(),
            ok: true,
            external_message_id: String::new(),
        })
    }
}

pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::routing::{get, post};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn exercises_m11_telegram_discord_slack_zulip_mattermost_and_hmac() {
        assert_eq!(all_channel_schemas().len(), 17);

        let app = Router::new()
            .route(
                "/botTOK123/getMe",
                get(|| async {
                    axum::Json(json!({"ok": true, "result": {"id": 42, "username": "dt_bot"}}))
                }),
            )
            .route(
                "/botTOK123/sendMessage",
                post(|| async { axum::Json(json!({"ok": true, "result": {"message_id": 99}})) }),
            )
            .route(
                "/users/@me",
                get(|| async {
                    axum::Json(json!({"id": "disc_1", "username": "DeepTutorDiscord"}))
                }),
            )
            .route(
                "/channels/c1/messages",
                post(|| async { axum::Json(json!({"id": "m_disc_7"})) }),
            )
            .route(
                "/auth.test",
                post(|| async {
                    axum::Json(json!({"ok": true, "user_id": "U123", "user": "dt_slack"}))
                }),
            )
            .route(
                "/chat.postMessage",
                post(|| async { axum::Json(json!({"ok": true, "ts": "1700000001.000100"})) }),
            )
            .route(
                "/api/v1/messages",
                post(|| async { axum::Json(json!({"result": "success", "id": 501})) }),
            )
            .route(
                "/api/v4/posts",
                post(|| async { axum::Json(json!({"id": "mm_post_1"})) }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let base = format!("http://{addr}");
        let client = ChannelClient::new().unwrap();

        let tg_me = client.telegram_get_me(&base, "TOK123").await.unwrap();
        assert_eq!(tg_me.username, "dt_bot");
        let tg_send = client
            .telegram_send_message(&base, "TOK123", "777", "Hello Telegram")
            .await
            .unwrap();
        assert_eq!(tg_send.external_message_id, "99");

        let inbound = ChannelClient::telegram_parse_update(&json!({
            "message": {"message_id": 10, "chat": {"id": 777}, "from": {"id": 888}, "text": "Explain SVD"}
        }))
        .unwrap();
        assert_eq!(inbound.text, "Explain SVD");

        let disc_me = client
            .discord_get_current_user(&base, "dtok")
            .await
            .unwrap();
        assert_eq!(disc_me.username, "DeepTutorDiscord");
        let disc_send = client
            .discord_send_message(&base, "dtok", "c1", "Hi Discord")
            .await
            .unwrap();
        assert_eq!(disc_send.external_message_id, "m_disc_7");

        let sl_me = client.slack_auth_test(&base, "xoxb-1").await.unwrap();
        assert_eq!(sl_me.username, "dt_slack");
        let sl_send = client
            .slack_post_message(&base, "xoxb-1", "C01", "Hi Slack")
            .await
            .unwrap();
        assert_eq!(sl_send.external_message_id, "1700000001.000100");

        // Slack HMAC-SHA256 verification + url_verification
        let secret = "my-signing-secret";
        let ts = "1700000000";
        let body = br#"{"type":"url_verification","challenge":"chal_xyz"}"#;
        let mut mac = HmacSha256::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(format!("v0:{ts}:").as_bytes());
        mac.update(body);
        let mut sig = String::from("v0=");
        for b in mac.finalize().into_bytes() {
            sig.push_str(&format!("{b:02x}"));
        }
        assert!(ChannelClient::slack_verify_signature(
            secret, ts, body, &sig
        ));
        assert!(!ChannelClient::slack_verify_signature(
            secret,
            ts,
            body,
            "v0=deadbeef"
        ));
        let parsed_val: Value = serde_json::from_slice(body).unwrap();
        assert!(matches!(
            ChannelClient::slack_parse_event(&parsed_val),
            SlackEventOutcome::UrlVerification { challenge } if challenge == "chal_xyz"
        ));

        let zulip = client
            .zulip_send_message(&base, "bot@example.com", "key", "general", "math", "Hi")
            .await
            .unwrap();
        assert_eq!(zulip.external_message_id, "501");

        let mm = client
            .mattermost_send_message(&base, "tok", "ch1", "Hi Mattermost")
            .await
            .unwrap();
        assert_eq!(mm.external_message_id, "mm_post_1");
    }
}
