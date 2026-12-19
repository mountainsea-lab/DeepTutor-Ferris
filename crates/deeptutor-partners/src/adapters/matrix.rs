//! Unified `MatrixAdapter` wrapping `MatrixClient` `/_matrix/client/v3/sync` (`Phase 1`).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter};
use crate::matrix::MatrixClient;
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

pub struct MatrixAdapter {
    account_id: String,
    homeserver: String,
    access_token: String,
    user_id: String,
    sync_timeout_ms: u64,
    poll_interval_ms: u64,
    since: Arc<Mutex<Option<String>>>,
}

impl MatrixAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let sync_timeout_ms = config
            .raw
            .get("sync_timeout_ms")
            .and_then(Value::as_u64)
            .unwrap_or(5_000);
        let poll_interval_ms = config
            .raw
            .get("poll_interval_ms")
            .and_then(Value::as_u64)
            .unwrap_or(120);
        Ok(Self {
            account_id: config.account_id.clone(),
            homeserver: config.str_field("homeserver"),
            access_token: config.str_field("access_token"),
            user_id: config.str_field("user_id"),
            sync_timeout_ms,
            poll_interval_ms,
            since: Arc::new(Mutex::new(None)),
        })
    }

    fn build_client(&self) -> Result<MatrixClient, PartnerError> {
        MatrixClient::new(&self.homeserver, &self.access_token, &self.user_id)
    }
}

impl ChannelAdapter for MatrixAdapter {
    fn channel_type(&self) -> &'static str {
        "matrix"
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
            reply_message: false,
            streaming: false,
            group_chat: true,
            max_text_len: 16_384,
            stream_edit_interval_ms: 1_000,
        }
    }

    fn is_long_lived(&self) -> bool {
        !self.homeserver.is_empty() && !self.access_token.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if !self.is_long_lived() {
                return Ok(());
            }
            let client = self.build_client()?;
            loop {
                if ctx.cancel.is_cancelled() {
                    return Ok(());
                }
                let since_token = self.since.lock().unwrap_or_else(|e| e.into_inner()).clone();
                let sync = tokio::select! {
                    () = ctx.cancel.cancelled() => return Ok(()),
                    res = client.sync_once(since_token.as_deref(), self.sync_timeout_ms) => res,
                };
                match sync {
                    Ok(batch) => {
                        ctx.mark_connected();
                        if !batch.next_batch.is_empty() {
                            *self.since.lock().unwrap_or_else(|e| e.into_inner()) =
                                Some(batch.next_batch);
                        }
                        for msg in batch.messages {
                            let inbound = InboundMessage {
                                channel_id: "matrix".to_string(),
                                account_id: self.account_id.clone(),
                                partner_id: ctx.partner_id.clone(),
                                sender_id: msg.sender_id,
                                conversation_id: msg.chat_id,
                                thread_id: None,
                                message_id: msg.message_id,
                                content: MessageContent::text(msg.text),
                                timestamp: now_unix_secs(),
                                is_group: true,
                                metadata: sanitize_metadata(json!({
                                    "encrypted_events_seen": batch.encrypted_events_seen
                                })),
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
                    Err(err) => return Err(err),
                }
            }
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            let client = self.build_client()?;
            let receipt = client
                .send_room_message(&message.conversation_id, &message.content.as_text(), None)
                .await?;
            Ok(MessageReceipt {
                channel_id: "matrix".to_string(),
                conversation_id: message.conversation_id,
                message_id: receipt.external_message_id,
                sent_at: now_unix_secs(),
            })
        })
    }
}

pub struct MatrixAdapterFactory;

impl AdapterFactory for MatrixAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "matrix"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(MatrixAdapter::from_config(config)?))
    }
}
