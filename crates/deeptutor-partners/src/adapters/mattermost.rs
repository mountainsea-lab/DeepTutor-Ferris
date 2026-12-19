//! Native Rust `MattermostAdapter` (`Phase 3.3`):
//! - Native Mattermost API v4 WebSocket (`/api/v4/websocket` + `authentication_challenge`)
//! - `posted` event dispatch with self-echo filtering, `group_policy` mention gating, and `root_id` threading
//! - REST v4 outbound `POST /api/v4/posts` and `PUT /api/v4/posts/{id}/patch` editing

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

pub struct MattermostAdapter {
    account_id: String,
    server_url: String,
    token: String,
    group_policy: String,
    reply_in_thread: bool,
    http: reqwest::Client,
    bot_identity: Arc<Mutex<(Option<String>, String)>>,
}

impl MattermostAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let raw_url = {
            let s = config.str_field("server_url");
            if s.is_empty() {
                config.str_field("url")
            } else {
                s
            }
        };
        let server_url = normalize_http_base(&raw_url);
        let token = {
            let t = config.str_field("bot_token");
            if t.is_empty() {
                config.str_field("token")
            } else {
                t
            }
        };
        let group_policy = {
            let p = config.str_field("group_policy");
            if p.is_empty() {
                "open".to_string()
            } else {
                p.to_ascii_lowercase()
            }
        };
        let reply_in_thread = config
            .raw
            .get("reply_in_thread")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            account_id: config.account_id.clone(),
            server_url,
            token,
            group_policy,
            reply_in_thread,
            http,
            bot_identity: Arc::new(Mutex::new((None, String::new()))),
        })
    }

    fn ws_url(&self) -> String {
        if let Some(rest) = self.server_url.strip_prefix("https://") {
            format!("wss://{rest}/api/v4/websocket")
        } else if let Some(rest) = self.server_url.strip_prefix("http://") {
            format!("ws://{rest}/api/v4/websocket")
        } else {
            String::new()
        }
    }

    async fn resolve_bot_identity(&self) -> Result<(), PartnerError> {
        let url = format!("{}/api/v4/users/me", self.server_url);
        let resp = self.http.get(&url).bearer_auth(&self.token).send().await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "Mattermost /users/me HTTP {}",
                resp.status()
            )));
        }
        let me: Value = resp.json().await?;
        let id = me
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .ok_or_else(|| PartnerError::Channel("Mattermost /users/me missing id".into()))?;
        let username = me
            .get("username")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        *self.bot_identity.lock().unwrap_or_else(|e| e.into_inner()) = (Some(id), username);
        Ok(())
    }

    fn parse_posted_event(&self, data: &Value, partner_id: &str) -> Option<InboundMessage> {
        let post: Value = match data.get("post") {
            Some(Value::String(s)) => serde_json::from_str(s).ok()?,
            Some(v @ Value::Object(_)) => v.clone(),
            _ => return None,
        };
        // Skip system posts (joins, topic updates, etc.)
        if !post
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("")
            .is_empty()
        {
            return None;
        }
        let sender_id = post
            .get("user_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let (bot_id, bot_username) = self
            .bot_identity
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if bot_id.as_deref() == Some(sender_id.as_str()) {
            return None;
        }

        let channel_id = post
            .get("channel_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        if channel_id.is_empty() {
            return None;
        }
        let channel_type = data
            .get("channel_type")
            .and_then(Value::as_str)
            .unwrap_or("D");
        let is_group = channel_type != "D";

        let raw_msg = post.get("message").and_then(Value::as_str).unwrap_or("");
        let mention_token = if !bot_username.is_empty() {
            format!("@{bot_username}")
        } else {
            String::new()
        };
        if is_group
            && self.group_policy == "mention"
            && !mention_token.is_empty()
            && !raw_msg
                .to_ascii_lowercase()
                .contains(&mention_token.to_ascii_lowercase())
        {
            return None;
        }

        let cleaned = if !mention_token.is_empty() {
            raw_msg.replace(&mention_token, "")
        } else {
            raw_msg.to_string()
        };
        let text = cleaned.trim().to_string();
        if text.is_empty() {
            return None;
        }

        let post_id = post
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let root_id = post
            .get("root_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| {
                if self.reply_in_thread && is_group && !post_id.is_empty() {
                    Some(post_id.clone())
                } else {
                    None
                }
            });

        Some(InboundMessage {
            channel_id: "mattermost".to_string(),
            account_id: self.account_id.clone(),
            partner_id: partner_id.to_string(),
            sender_id,
            conversation_id: channel_id,
            thread_id: if is_group { root_id } else { None },
            message_id: post_id,
            content: MessageContent::text(text),
            timestamp: now_unix_secs(),
            is_group,
            metadata: sanitize_metadata(json!({ "channel_type": channel_type })),
        })
    }
}

fn normalize_http_base(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return String::new();
    }
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        trimmed.to_string()
    } else {
        format!("https://{trimmed}")
    }
}

impl ChannelAdapter for MattermostAdapter {
    fn channel_type(&self) -> &'static str {
        "mattermost"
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
            max_text_len: 16_000,
            stream_edit_interval_ms: 800,
        }
    }

    fn is_long_lived(&self) -> bool {
        !self.server_url.is_empty() && !self.token.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if !self.is_long_lived() {
                return Ok(());
            }
            self.resolve_bot_identity().await?;
            let ws_url = self.ws_url();
            let (ws_stream, _) = tokio_tungstenite::connect_async(&ws_url)
                .await
                .map_err(|e| PartnerError::Channel(format!("Mattermost WS connect error: {e}")))?;
            let (mut write, mut read) = ws_stream.split();

            let auth = json!({
                "seq": 1,
                "action": "authentication_challenge",
                "data": { "token": self.token }
            });
            write
                .send(WsMessage::Text(auth.to_string().into()))
                .await
                .map_err(|e| {
                    PartnerError::Channel(format!("Mattermost WS auth send error: {e}"))
                })?;
            ctx.mark_connected();

            loop {
                tokio::select! {
                    () = ctx.cancel.cancelled() => {
                        let _ = write.send(WsMessage::Close(None)).await;
                        return Ok(());
                    }
                    maybe_msg = read.next() => {
                        let Some(ws_res) = maybe_msg else {
                            return Err(PartnerError::Channel("Mattermost WS closed".into()));
                        };
                        let ws_msg = ws_res.map_err(|e| {
                            PartnerError::Channel(format!("Mattermost WS read error: {e}"))
                        })?;
                        match ws_msg {
                            WsMessage::Text(txt) => {
                                let frame: Value = match serde_json::from_str(&txt) {
                                    Ok(v) => v,
                                    Err(_) => continue,
                                };
                                ctx.touch_event();
                                if frame.get("event").and_then(Value::as_str) == Some("posted")
                                    && let Some(data) = frame.get("data")
                                    && let Some(inbound) = self.parse_posted_event(data, &ctx.partner_id)
                                    && ctx.inbound_tx.send(inbound).await.is_err()
                                {
                                    return Ok(());
                                }
                            }
                            WsMessage::Ping(p) => {
                                let _ = write.send(WsMessage::Pong(p)).await;
                            }
                            WsMessage::Close(_) => {
                                return Err(PartnerError::Channel("Mattermost WS closed by server".into()));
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
            let url = format!("{}/api/v4/posts", self.server_url);
            let mut body = json!({
                "channel_id": message.conversation_id,
                "message": message.content.as_text(),
            });
            if let Some(ref root_id) = message.thread_id
                && !root_id.trim().is_empty()
            {
                body["root_id"] = json!(root_id);
            }
            let resp = self
                .http
                .post(&url)
                .bearer_auth(&self.token)
                .json(&body)
                .send()
                .await?;
            if !resp.status().is_success() {
                return Err(PartnerError::Channel(format!(
                    "Mattermost post HTTP {}",
                    resp.status()
                )));
            }
            let val: Value = resp.json().await?;
            let id = val
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            Ok(MessageReceipt {
                channel_id: "mattermost".to_string(),
                conversation_id: message.conversation_id,
                message_id: id,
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
            "{}/api/v4/posts/{}/patch",
            self.server_url, receipt.message_id
        );
        let body = json!({ "message": new_text });
        Box::pin(async move {
            let resp = self
                .http
                .put(&url)
                .bearer_auth(&self.token)
                .json(&body)
                .send()
                .await?;
            if !resp.status().is_success() {
                return Err(PartnerError::Channel(format!(
                    "Mattermost patch post HTTP {}",
                    resp.status()
                )));
            }
            Ok(())
        })
    }
}

pub struct MattermostAdapterFactory;

impl AdapterFactory for MattermostAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "mattermost"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(MattermostAdapter::from_config(config)?))
    }
}
