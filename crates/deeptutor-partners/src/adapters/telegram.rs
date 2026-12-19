//! Unified `TelegramAdapter` wrapping `ChannelClient` Bot API long-polling & message edits (`Phase 1`).

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use serde_json::{Value, json};

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter};
use crate::channels::ChannelClient;
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

pub struct TelegramAdapter {
    account_id: String,
    token: String,
    api_base: String,
    poll_timeout_secs: u64,
    poll_interval_ms: u64,
    client: ChannelClient,
    /// Last acknowledged Telegram `update_id + 1` (`-1` means none yet), preserved across reconnects.
    offset: Arc<AtomicI64>,
}

impl TelegramAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let token = config.str_field("token");
        let api_base = {
            let raw = config.str_field("api_base");
            if raw.is_empty() {
                "https://api.telegram.org".to_string()
            } else {
                raw
            }
        };
        let poll_timeout_secs = config
            .raw
            .get("poll_timeout_secs")
            .and_then(Value::as_u64)
            .unwrap_or(5);
        let poll_interval_ms = config
            .raw
            .get("poll_interval_ms")
            .and_then(Value::as_u64)
            .unwrap_or(120);
        Ok(Self {
            account_id: config.account_id.clone(),
            token,
            api_base,
            poll_timeout_secs,
            poll_interval_ms,
            client: ChannelClient::new()?,
            offset: Arc::new(AtomicI64::new(-1)),
        })
    }
}

impl ChannelAdapter for TelegramAdapter {
    fn channel_type(&self) -> &'static str {
        "telegram"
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
            max_text_len: 4096,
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
            loop {
                if ctx.cancel.is_cancelled() {
                    return Ok(());
                }
                let cur = self.offset.load(Ordering::Relaxed);
                let opt = if cur < 0 { None } else { Some(cur) };

                let poll = tokio::select! {
                    () = ctx.cancel.cancelled() => return Ok(()),
                    res = self.client.telegram_get_updates(
                        &self.api_base,
                        &self.token,
                        opt,
                        self.poll_timeout_secs,
                    ) => res,
                };

                match poll {
                    Ok((updates, next_off)) => {
                        ctx.mark_connected();
                        if let Some(no) = next_off {
                            self.offset.store(no, Ordering::Relaxed);
                        }
                        for (uid, msg) in updates {
                            let is_group = msg.chat_id.starts_with('-');
                            let message_id = if msg.message_id.trim().is_empty() {
                                uid.to_string()
                            } else {
                                msg.message_id
                            };
                            let inbound = InboundMessage {
                                channel_id: "telegram".to_string(),
                                account_id: self.account_id.clone(),
                                partner_id: ctx.partner_id.clone(),
                                sender_id: msg.sender_id,
                                conversation_id: msg.chat_id,
                                thread_id: None,
                                message_id,
                                content: MessageContent::text(msg.text),
                                timestamp: now_unix_secs(),
                                is_group,
                                metadata: sanitize_metadata(json!({ "update_id": uid })),
                            };
                            if ctx.inbound_tx.send(inbound).await.is_err() {
                                return Ok(());
                            }
                        }
                        tokio::select! {
                            () = ctx.cancel.cancelled() => return Ok(()),
                            () = tokio::time::sleep(Duration::from_millis(self.poll_interval_ms)) => {}
                        }
                    }
                    Err(err) => {
                        // Bubble up so ChannelSupervisor applies unified exponential backoff.
                        return Err(err);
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
            let receipt = self
                .client
                .telegram_send_message_with_reply(
                    &self.api_base,
                    &self.token,
                    &message.conversation_id,
                    &message.content.as_text(),
                    message.reply_to.as_deref(),
                )
                .await?;
            Ok(MessageReceipt {
                channel_id: "telegram".to_string(),
                conversation_id: message.conversation_id,
                message_id: receipt.external_message_id,
                sent_at: now_unix_secs(),
            })
        })
    }

    fn edit_message(
        &self,
        receipt: &MessageReceipt,
        new_text: &str,
    ) -> BoxFuture<'_, Result<(), PartnerError>> {
        let chat_id = receipt.conversation_id.clone();
        let message_id = receipt.message_id.clone();
        let text = new_text.to_string();
        Box::pin(async move {
            self.client
                .telegram_edit_message_text(
                    &self.api_base,
                    &self.token,
                    &chat_id,
                    &message_id,
                    &text,
                )
                .await
        })
    }
}

pub struct TelegramAdapterFactory;

impl AdapterFactory for TelegramAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "telegram"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(TelegramAdapter::from_config(config)?))
    }
}
