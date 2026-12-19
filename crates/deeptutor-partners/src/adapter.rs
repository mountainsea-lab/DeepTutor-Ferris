//! Core `ChannelAdapter` & `AdapterFactory` abstractions (`Phase 1`).
//!
//! Uses boxed futures (`BoxFuture`) instead of proc-macro crates so `Arc<dyn ChannelAdapter>`
//! stays zero-dependency, object-safe, and fast to compile under Rust Edition 2024.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};

use serde_json::Value;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::PartnerError;
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, ChannelConnectionState, ChannelHealth,
    ChannelSetupState, InboundMessage, MessageReceipt, OutboundMessage, now_unix_secs,
};

/// Object-safe boxed async return type for `ChannelAdapter`.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Result of parsing and verifying an inbound HTTP webhook request.
#[derive(Debug, Clone)]
pub enum WebhookOutcome {
    /// Platform URL verification / challenge payload to echo synchronously.
    Challenge(Value),
    /// Verified user message to enqueue into the unified `MessageBus`.
    Message(Box<InboundMessage>),
    /// Non-actionable event (bot echo, delivery receipt, unknown event type).
    Ignored,
}

/// Runtime context supplied to long-lived `ChannelAdapter::run` loops.
#[derive(Clone)]
pub struct AdapterContext {
    pub partner_id: String,
    pub account_id: String,
    pub cancel: CancellationToken,
    pub inbound_tx: mpsc::Sender<InboundMessage>,
    pub health: Arc<RwLock<ChannelHealth>>,
}

impl AdapterContext {
    pub fn mark_connected(&self) {
        if let Ok(mut h) = self.health.write() {
            h.connected = true;
            h.state = ChannelConnectionState::Connected;
            h.last_error = None;
        }
    }

    pub fn mark_reconnecting(&self, err: impl Into<String>) {
        if let Ok(mut h) = self.health.write() {
            h.connected = false;
            h.state = ChannelConnectionState::Reconnecting;
            h.reconnect_count += 1;
            h.last_error = Some(err.into());
        }
    }

    pub fn mark_stopped(&self) {
        if let Ok(mut h) = self.health.write() {
            h.connected = false;
            h.state = ChannelConnectionState::Stopped;
        }
    }

    pub fn set_setup_state(
        &self,
        status: impl Into<String>,
        message: impl Into<String>,
        qr: Option<String>,
    ) {
        if let Ok(mut h) = self.health.write() {
            let rev = h.setup_state.as_ref().map(|s| s.revision + 1).unwrap_or(1);
            h.setup_state = Some(ChannelSetupState {
                status: status.into(),
                message: message.into(),
                qr_payload: qr,
                revision: rev,
            });
        }
    }

    pub fn touch_event(&self) {
        if let Ok(mut h) = self.health.write() {
            h.last_event_at = Some(now_unix_secs());
        }
    }

    pub fn snapshot(&self) -> ChannelHealth {
        self.health
            .read()
            .map(|h| h.clone())
            .unwrap_or_else(|e| e.into_inner().clone())
    }
}

/// Platform-neutral adapter implemented by every IM channel (Telegram, Matrix, Webhook, Feishu, ...).
pub trait ChannelAdapter: Send + Sync {
    /// Stable channel identifier (e.g. `"telegram"`, `"matrix"`, `"webhook"`, `"feishu"`).
    fn channel_type(&self) -> &'static str;

    /// Multi-account identifier (defaults to `"default"`).
    fn account_id(&self) -> &str {
        "default"
    }

    /// Advertised platform capabilities & text/streaming limits.
    fn capabilities(&self) -> ChannelCapabilities;

    /// Whether `ChannelSupervisor` should spawn a background `run()` loop for this adapter
    /// (true for polling/WebSocket channels; false for pure inbound-webhook channels).
    fn is_long_lived(&self) -> bool {
        false
    }

    /// Background receive loop for polling or WebSocket channels.
    ///
    /// Implementations must select on `ctx.cancel.cancelled()` for clean shutdown and push
    /// normalized messages to `ctx.inbound_tx`.
    fn run(&self, _ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async { Ok(()) })
    }

    /// Verify and parse an HTTP webhook request into a `WebhookOutcome`.
    fn handle_webhook(
        &self,
        _headers: &HashMap<String, String>,
        _query: &HashMap<String, String>,
        _body: &[u8],
    ) -> BoxFuture<'_, Result<WebhookOutcome, PartnerError>> {
        Box::pin(async {
            Err(PartnerError::Channel(format!(
                "channel `{}` does not accept inbound webhooks",
                self.channel_type()
            )))
        })
    }

    /// Deliver an outbound message back to the platform.
    fn send(&self, message: OutboundMessage)
    -> BoxFuture<'_, Result<MessageReceipt, PartnerError>>;

    /// Edit a previously sent message (used for throttled streaming updates on capable channels).
    fn edit_message(
        &self,
        _receipt: &MessageReceipt,
        _new_text: &str,
    ) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async {
            Err(PartnerError::Channel(format!(
                "channel `{}` does not support edit_message",
                self.channel_type()
            )))
        })
    }

    /// Snapshot current adapter health.
    fn health(&self) -> BoxFuture<'_, ChannelHealth> {
        let ch = self.channel_type().to_string();
        let acc = self.account_id().to_string();
        Box::pin(async move { ChannelHealth::new(ch, acc, true) })
    }
}

/// Factory registered in `ChannelRegistry` to build adapter instances per partner account config.
pub trait AdapterFactory: Send + Sync {
    fn channel_type(&self) -> &'static str;

    fn build(&self, config: &ChannelAccountConfig)
    -> Result<Arc<dyn ChannelAdapter>, PartnerError>;
}
