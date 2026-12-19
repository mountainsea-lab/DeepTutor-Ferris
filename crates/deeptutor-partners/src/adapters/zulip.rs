//! Native Rust `ZulipAdapter` (`Phase 3.4`):
//! - Pure HTTP Basic Auth Event Queue long-polling (`GET /api/v1/users/me`,
//!   `POST /api/v1/register`, `GET /api/v1/events`) with `BAD_EVENT_QUEUE_ID` recovery
//! - Stream (`stream:{name}:{topic}`) and Private (`pm:{user_id}`) routing + message edits

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter};
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

#[derive(Debug, Clone)]
enum ZulipTarget {
    Stream { stream: String, topic: String },
    Private { user_id: i64 },
}

pub struct ZulipAdapter {
    account_id: String,
    site: String,
    email: String,
    api_key: String,
    group_policy: String,
    poll_interval_ms: u64,
    http: reqwest::Client,
    bot_user_id: Arc<Mutex<Option<i64>>>,
    targets: Arc<Mutex<HashMap<String, ZulipTarget>>>,
}

impl ZulipAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let site = config.str_field("site").trim_end_matches('/').to_string();
        let group_policy = {
            let p = config.str_field("group_policy");
            if p.is_empty() {
                "open".to_string()
            } else {
                p.to_ascii_lowercase()
            }
        };
        let poll_interval_ms = config
            .raw
            .get("poll_interval_ms")
            .and_then(Value::as_u64)
            .unwrap_or(100);
        let timeout_secs = config
            .raw
            .get("timeout")
            .and_then(Value::as_u64)
            .unwrap_or(60);
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(timeout_secs + 10))
            .build()?;
        Ok(Self {
            account_id: config.account_id.clone(),
            site,
            email: config.str_field("email"),
            api_key: config.str_field("api_key"),
            group_policy,
            poll_interval_ms,
            http,
            bot_user_id: Arc::new(Mutex::new(None)),
            targets: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    async fn resolve_profile(&self) -> Result<(), PartnerError> {
        let url = format!("{}/api/v1/users/me", self.site);
        let val: Value = self
            .http
            .get(&url)
            .basic_auth(&self.email, Some(&self.api_key))
            .send()
            .await?
            .json()
            .await?;
        if val.get("result").and_then(Value::as_str) != Some("success") {
            return Err(PartnerError::Channel(format!(
                "Zulip /users/me failed: {val}"
            )));
        }
        if let Some(uid) = val.get("user_id").and_then(Value::as_i64) {
            *self.bot_user_id.lock().unwrap_or_else(|e| e.into_inner()) = Some(uid);
        }
        Ok(())
    }

    async fn register_queue(&self) -> Result<(String, i64), PartnerError> {
        let url = format!("{}/api/v1/register", self.site);
        let val: Value = self
            .http
            .post(&url)
            .basic_auth(&self.email, Some(&self.api_key))
            .form(&[("event_types", r#"["message"]"#)])
            .send()
            .await?
            .json()
            .await?;
        if val.get("result").and_then(Value::as_str) != Some("success") {
            return Err(PartnerError::Channel(format!(
                "Zulip /register failed: {val}"
            )));
        }
        let qid = val
            .get("queue_id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| PartnerError::Channel("Zulip /register missing queue_id".into()))?
            .to_string();
        let last_ev = val
            .get("last_event_id")
            .and_then(Value::as_i64)
            .unwrap_or(-1);
        Ok((qid, last_ev))
    }

    fn parse_message_event(&self, event: &Value, partner_id: &str) -> Option<InboundMessage> {
        let msg = event.get("message")?;
        let sender_email = msg
            .get("sender_email")
            .and_then(Value::as_str)
            .unwrap_or("");
        let sender_id_num = msg.get("sender_id").and_then(Value::as_i64).unwrap_or(0);
        let bot_uid = *self.bot_user_id.lock().unwrap_or_else(|e| e.into_inner());
        if (!sender_email.is_empty() && sender_email.eq_ignore_ascii_case(&self.email))
            || (bot_uid.is_some() && bot_uid == Some(sender_id_num))
        {
            return None;
        }

        let content = msg
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if content.is_empty() {
            return None;
        }
        let msg_type = msg.get("type").and_then(Value::as_str).unwrap_or("");
        let msg_id = msg.get("id").map(|v| v.to_string()).unwrap_or_default();

        let (conversation_id, is_group, target) = match msg_type {
            "stream" => {
                if self.group_policy == "mention" {
                    let flags = event
                        .get("flags")
                        .or_else(|| msg.get("flags"))
                        .and_then(Value::as_array);
                    let mentioned = flags.is_some_and(|arr| {
                        arr.iter().filter_map(Value::as_str).any(|f| {
                            matches!(
                                f,
                                "mentioned"
                                    | "wildcard_mentioned"
                                    | "stream_wildcard_mentioned"
                                    | "topic_wildcard_mentioned"
                            )
                        })
                    });
                    if !mentioned {
                        return None;
                    }
                }
                let stream = msg
                    .get("display_recipient")
                    .and_then(|v| v.as_str().or_else(|| v.get("name").and_then(Value::as_str)))
                    .unwrap_or("general")
                    .to_string();
                let topic = msg
                    .get("subject")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("(no topic)")
                    .to_string();
                let cid = format!("stream:{stream}:{topic}");
                (cid, true, ZulipTarget::Stream { stream, topic })
            }
            "private" => {
                let cid = format!("pm:{sender_id_num}");
                (
                    cid,
                    false,
                    ZulipTarget::Private {
                        user_id: sender_id_num,
                    },
                )
            }
            _ => return None,
        };

        self.targets
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(conversation_id.clone(), target);

        let sender_id = if sender_email.is_empty() {
            sender_id_num.to_string()
        } else {
            sender_email.to_string()
        };

        Some(InboundMessage {
            channel_id: "zulip".to_string(),
            account_id: self.account_id.clone(),
            partner_id: partner_id.to_string(),
            sender_id,
            conversation_id,
            thread_id: None,
            message_id: msg_id,
            content: MessageContent::text(content),
            timestamp: now_unix_secs(),
            is_group,
            metadata: sanitize_metadata(json!({ "msg_type": msg_type })),
        })
    }
}

impl ChannelAdapter for ZulipAdapter {
    fn channel_type(&self) -> &'static str {
        "zulip"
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
            reply_message: false,
            streaming: false,
            group_chat: true,
            max_text_len: 10_000,
            stream_edit_interval_ms: 1_000,
        }
    }

    fn is_long_lived(&self) -> bool {
        !self.site.is_empty() && !self.email.is_empty() && !self.api_key.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if !self.is_long_lived() {
                return Ok(());
            }
            self.resolve_profile().await?;
            let (mut queue_id, mut last_event_id) = self.register_queue().await?;
            ctx.mark_connected();

            loop {
                if ctx.cancel.is_cancelled() {
                    return Ok(());
                }
                let url = format!(
                    "{}/api/v1/events?queue_id={}&last_event_id={}",
                    self.site, queue_id, last_event_id
                );
                let resp_res = tokio::select! {
                    () = ctx.cancel.cancelled() => return Ok(()),
                    r = self.http.get(&url).basic_auth(&self.email, Some(&self.api_key)).send() => r,
                };
                let resp = match resp_res {
                    Ok(r) => r,
                    Err(e) if e.is_timeout() => continue,
                    Err(e) => return Err(PartnerError::Http(e)),
                };
                let val: Value = resp.json().await?;
                if val.get("code").and_then(Value::as_str) == Some("BAD_EVENT_QUEUE_ID") {
                    let (new_q, new_id) = self.register_queue().await?;
                    queue_id = new_q;
                    last_event_id = new_id;
                    continue;
                }
                if val.get("result").and_then(Value::as_str) != Some("success") {
                    return Err(PartnerError::Channel(format!("Zulip /events error: {val}")));
                }
                ctx.touch_event();

                if let Some(events) = val.get("events").and_then(Value::as_array) {
                    for ev in events {
                        if let Some(id) = ev.get("id").and_then(Value::as_i64) {
                            last_event_id = last_event_id.max(id);
                        }
                        if ev.get("type").and_then(Value::as_str) == Some("message")
                            && let Some(inbound) = self.parse_message_event(ev, &ctx.partner_id)
                            && ctx.inbound_tx.send(inbound).await.is_err()
                        {
                            return Ok(());
                        }
                    }
                }

                tokio::select! {
                    () = ctx.cancel.cancelled() => return Ok(()),
                    () = tokio::time::sleep(Duration::from_millis(self.poll_interval_ms)) => {}
                }
            }
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            let url = format!("{}/api/v1/messages", self.site);
            let target = self
                .targets
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&message.conversation_id)
                .cloned();
            let text = message.content.as_text();

            let form: Vec<(String, String)> = match target {
                Some(ZulipTarget::Stream { stream, topic }) => vec![
                    ("type".into(), "stream".into()),
                    ("to".into(), stream),
                    ("topic".into(), topic),
                    ("content".into(), text),
                ],
                Some(ZulipTarget::Private { user_id }) => vec![
                    ("type".into(), "private".into()),
                    ("to".into(), format!("[{user_id}]")),
                    ("content".into(), text),
                ],
                None => {
                    if let Some(rest) = message.conversation_id.strip_prefix("stream:") {
                        let (stream, topic) = rest.split_once(':').unwrap_or((rest, "(no topic)"));
                        vec![
                            ("type".into(), "stream".into()),
                            ("to".into(), stream.into()),
                            ("topic".into(), topic.into()),
                            ("content".into(), text),
                        ]
                    } else if let Some(uid) = message.conversation_id.strip_prefix("pm:") {
                        vec![
                            ("type".into(), "private".into()),
                            ("to".into(), format!("[{uid}]")),
                            ("content".into(), text),
                        ]
                    } else {
                        vec![
                            ("type".into(), "private".into()),
                            ("to".into(), message.conversation_id.clone()),
                            ("content".into(), text),
                        ]
                    }
                }
            };

            let val: Value = self
                .http
                .post(&url)
                .basic_auth(&self.email, Some(&self.api_key))
                .form(&form)
                .send()
                .await?
                .json()
                .await?;
            if val.get("result").and_then(Value::as_str) != Some("success") {
                return Err(PartnerError::Channel(format!(
                    "Zulip send message error: {val}"
                )));
            }
            let id = val.get("id").map(|v| v.to_string()).unwrap_or_default();
            Ok(MessageReceipt {
                channel_id: "zulip".to_string(),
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
        let url = format!("{}/api/v1/messages/{}", self.site, receipt.message_id);
        let content = new_text.to_string();
        Box::pin(async move {
            let val: Value = self
                .http
                .patch(&url)
                .basic_auth(&self.email, Some(&self.api_key))
                .form(&[("content", content)])
                .send()
                .await?
                .json()
                .await?;
            if val.get("result").and_then(Value::as_str) != Some("success") {
                return Err(PartnerError::Channel(format!(
                    "Zulip edit message error: {val}"
                )));
            }
            Ok(())
        })
    }
}

pub struct ZulipAdapterFactory;

impl AdapterFactory for ZulipAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "zulip"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(ZulipAdapter::from_config(config)?))
    }
}
