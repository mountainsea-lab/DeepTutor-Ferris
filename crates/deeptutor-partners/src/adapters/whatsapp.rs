//! Native Rust `WhatsAppAdapter` (`Phase 3.7`):
//! WebSocket client for Baileys / WhatsApp Node bridge (`bridge_url` + optional `bridge_token`):
//! - Sends `{"type":"auth","token":"..."}` handshake when `bridge_token` is configured
//! - Surfaces bridge `{"type":"qr"}` login payloads directly to `ChannelHealth.setup_state`
//! - Handles `{"type":"status"}` and `{"type":"message"}` inbound frames and `{"type":"send"}` replies

use std::sync::{Arc, Mutex};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter};
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

pub struct WhatsAppAdapter {
    account_id: String,
    bridge_url: String,
    bridge_token: String,
    ws_outbound: Arc<Mutex<Option<mpsc::UnboundedSender<String>>>>,
}

impl WhatsAppAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        Ok(Self {
            account_id: config.account_id.clone(),
            bridge_url: config.str_field("bridge_url"),
            bridge_token: config.str_field("bridge_token"),
            ws_outbound: Arc::new(Mutex::new(None)),
        })
    }

    fn parse_bridge_message(&self, data: &Value, partner_id: &str) -> Option<InboundMessage> {
        let sender = data.get("sender").and_then(Value::as_str).unwrap_or("");
        let pn = data.get("pn").and_then(Value::as_str).unwrap_or("");
        let content = data
            .get("content")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if content.is_empty() || (sender.is_empty() && pn.is_empty()) {
            return None;
        }
        let raw_uid = if !pn.is_empty() { pn } else { sender };
        let sender_id = raw_uid.split('@').next().unwrap_or(raw_uid).to_string();
        let conversation_id = if !sender.is_empty() {
            sender.to_string()
        } else {
            raw_uid.to_string()
        };
        let message_id = data
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let is_group = data
            .get("isGroup")
            .and_then(Value::as_bool)
            .unwrap_or(false);

        Some(InboundMessage {
            channel_id: "whatsapp".to_string(),
            account_id: self.account_id.clone(),
            partner_id: partner_id.to_string(),
            sender_id,
            conversation_id,
            thread_id: None,
            message_id,
            content: MessageContent::text(content),
            timestamp: now_unix_secs(),
            is_group,
            metadata: sanitize_metadata(json!({ "is_group": is_group })),
        })
    }
}

impl ChannelAdapter for WhatsAppAdapter {
    fn channel_type(&self) -> &'static str {
        "whatsapp"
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
            rich_text: false,
            edit_message: false,
            reply_message: false,
            streaming: false,
            group_chat: true,
            max_text_len: 4000,
            stream_edit_interval_ms: 1_000,
        }
    }

    fn is_long_lived(&self) -> bool {
        !self.bridge_url.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if self.bridge_url.is_empty() {
                return Ok(());
            }
            let (ws_stream, _) = tokio_tungstenite::connect_async(&self.bridge_url)
                .await
                .map_err(|e| PartnerError::Channel(format!("WhatsApp bridge WS error: {e}")))?;
            let (mut write, mut read) = ws_stream.split();

            if !self.bridge_token.is_empty() {
                let auth = json!({ "type": "auth", "token": self.bridge_token });
                write
                    .send(WsMessage::Text(auth.to_string().into()))
                    .await
                    .map_err(|e| PartnerError::Channel(format!("WhatsApp auth send error: {e}")))?;
            }

            let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
            *self.ws_outbound.lock().unwrap_or_else(|e| e.into_inner()) = Some(out_tx);
            ctx.mark_connected();

            let result = loop {
                tokio::select! {
                    () = ctx.cancel.cancelled() => {
                        let _ = write.send(WsMessage::Close(None)).await;
                        break Ok(());
                    }
                    maybe_out = out_rx.recv() => {
                        if let Some(payload) = maybe_out
                            && let Err(e) = write.send(WsMessage::Text(payload.into())).await
                        {
                            break Err(PartnerError::Channel(format!("WhatsApp bridge write error: {e}")));
                        }
                    }
                    maybe_msg = read.next() => {
                        let Some(ws_res) = maybe_msg else {
                            break Err(PartnerError::Channel("WhatsApp bridge WS closed".into()));
                        };
                        let ws_msg = match ws_res {
                            Ok(m) => m,
                            Err(e) => break Err(PartnerError::Channel(format!("WhatsApp bridge read error: {e}"))),
                        };
                        match ws_msg {
                            WsMessage::Text(txt) => {
                                let data: Value = match serde_json::from_str(&txt) {
                                    Ok(v) => v,
                                    Err(_) => continue,
                                };
                                ctx.touch_event();
                                match data.get("type").and_then(Value::as_str).unwrap_or("") {
                                    "message" => {
                                        if let Some(inbound) = self.parse_bridge_message(&data, &ctx.partner_id)
                                            && ctx.inbound_tx.send(inbound).await.is_err()
                                        {
                                            break Ok(());
                                        }
                                    }
                                    "status" => {
                                        if data.get("status").and_then(Value::as_str) == Some("connected") {
                                            ctx.mark_connected();
                                        }
                                    }
                                    "qr" => {
                                        let qr = data
                                            .get("qr")
                                            .or_else(|| data.get("payload"))
                                            .or_else(|| data.get("data"))
                                            .and_then(Value::as_str)
                                            .unwrap_or("")
                                            .to_string();
                                        ctx.set_setup_state(
                                            "waiting_for_scan",
                                            "Scan WhatsApp bridge QR code to connect.",
                                            (!qr.is_empty()).then_some(qr),
                                        );
                                    }
                                    "error" => {
                                        let msg = data
                                            .get("error")
                                            .and_then(Value::as_str)
                                            .unwrap_or("WhatsApp bridge error");
                                        ctx.set_setup_state("error", msg, None);
                                    }
                                    _ => {}
                                }
                            }
                            WsMessage::Ping(p) => {
                                let _ = write.send(WsMessage::Pong(p)).await;
                            }
                            WsMessage::Close(_) => {
                                break Err(PartnerError::Channel("WhatsApp bridge closed by server".into()));
                            }
                            _ => {}
                        }
                    }
                }
            };

            *self.ws_outbound.lock().unwrap_or_else(|e| e.into_inner()) = None;
            result
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            let tx = self
                .ws_outbound
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .ok_or_else(|| PartnerError::Channel("WhatsApp bridge not connected".into()))?;
            let payload = json!({
                "type": "send",
                "to": message.conversation_id,
                "text": message.content.as_text(),
            });
            tx.send(payload.to_string())
                .map_err(|_| PartnerError::Channel("WhatsApp outbound channel closed".into()))?;
            Ok(MessageReceipt {
                channel_id: "whatsapp".to_string(),
                conversation_id: message.conversation_id,
                message_id: String::new(),
                sent_at: now_unix_secs(),
            })
        })
    }
}

pub struct WhatsAppAdapterFactory;

impl AdapterFactory for WhatsAppAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "whatsapp"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(WhatsAppAdapter::from_config(config)?))
    }
}
