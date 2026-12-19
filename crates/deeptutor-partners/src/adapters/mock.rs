//! In-memory `MockAdapter` for deterministic end-to-end testing of `ChannelSupervisor`,
//! `MessageBus`, `StreamingResponseRouter`, backoff reconnects, and dead-letter queues.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::{Mutex as AsyncMutex, mpsc};

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter};
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageReceipt, OutboundMessage,
    now_unix_secs,
};

/// Fully controllable in-memory channel adapter for unit and integration tests.
pub struct MockAdapter {
    account_id: String,
    capabilities: ChannelCapabilities,
    inbound_tx: mpsc::UnboundedSender<InboundMessage>,
    inbound_rx: Arc<AsyncMutex<mpsc::UnboundedReceiver<InboundMessage>>>,
    sent: Arc<Mutex<Vec<OutboundMessage>>>,
    edits: Arc<Mutex<Vec<(String, String)>>>,
    msg_seq: AtomicU64,
    remaining_run_failures: AtomicUsize,
    remaining_send_failures: AtomicUsize,
    fail_edits: AtomicBool,
}

impl MockAdapter {
    pub fn new(account_id: impl Into<String>) -> Self {
        Self::with_capabilities(account_id, ChannelCapabilities::default())
    }

    pub fn with_capabilities(
        account_id: impl Into<String>,
        capabilities: ChannelCapabilities,
    ) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        Self {
            account_id: account_id.into(),
            capabilities,
            inbound_tx: tx,
            inbound_rx: Arc::new(AsyncMutex::new(rx)),
            sent: Arc::new(Mutex::new(Vec::new())),
            edits: Arc::new(Mutex::new(Vec::new())),
            msg_seq: AtomicU64::new(1),
            remaining_run_failures: AtomicUsize::new(0),
            remaining_send_failures: AtomicUsize::new(0),
            fail_edits: AtomicBool::new(false),
        }
    }

    /// Inject a simulated inbound message into the running adapter loop.
    pub fn inject_inbound(&self, msg: InboundMessage) {
        let _ = self.inbound_tx.send(msg);
    }

    /// Cause the next `n` `run()` invocations to fail immediately to test reconnect backoff.
    pub fn fail_run_times(&self, n: usize) {
        self.remaining_run_failures.store(n, Ordering::SeqCst);
    }

    /// Cause the next `n` `send()` calls to fail to test retry backoff & dead-letter logging.
    pub fn fail_send_times(&self, n: usize) {
        self.remaining_send_failures.store(n, Ordering::SeqCst);
    }

    /// Toggle whether `edit_message()` returns an error to test streaming fallback behavior.
    pub fn set_fail_edits(&self, fail: bool) {
        self.fail_edits.store(fail, Ordering::SeqCst);
    }

    pub fn sent_messages(&self) -> Vec<OutboundMessage> {
        self.sent.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn edited_messages(&self) -> Vec<(String, String)> {
        self.edits.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }
}

impl ChannelAdapter for MockAdapter {
    fn channel_type(&self) -> &'static str {
        "mock"
    }

    fn account_id(&self) -> &str {
        &self.account_id
    }

    fn capabilities(&self) -> ChannelCapabilities {
        self.capabilities.clone()
    }

    fn is_long_lived(&self) -> bool {
        true
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            let prev =
                self.remaining_run_failures
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                        if v > 0 { Some(v - 1) } else { None }
                    });
            if prev.is_ok() {
                return Err(PartnerError::Channel(
                    "mock simulated connection drop".to_string(),
                ));
            }

            ctx.mark_connected();
            let mut rx = self.inbound_rx.lock().await;
            loop {
                tokio::select! {
                    () = ctx.cancel.cancelled() => return Ok(()),
                    maybe_msg = rx.recv() => {
                        match maybe_msg {
                            Some(msg) => {
                                if ctx.inbound_tx.send(msg).await.is_err() {
                                    return Ok(());
                                }
                            }
                            None => return Ok(()),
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
            let prev =
                self.remaining_send_failures
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                        if v > 0 { Some(v - 1) } else { None }
                    });
            if prev.is_ok() {
                return Err(PartnerError::Channel(
                    "mock simulated outbound delivery failure".to_string(),
                ));
            }

            let seq = self.msg_seq.fetch_add(1, Ordering::Relaxed);
            let receipt = MessageReceipt {
                channel_id: "mock".to_string(),
                conversation_id: message.conversation_id.clone(),
                message_id: format!("mock_msg_{seq}"),
                sent_at: now_unix_secs(),
            };
            self.sent
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(message);
            Ok(receipt)
        })
    }

    fn edit_message(
        &self,
        receipt: &MessageReceipt,
        new_text: &str,
    ) -> BoxFuture<'_, Result<(), PartnerError>> {
        let msg_id = receipt.message_id.clone();
        let text = new_text.to_string();
        Box::pin(async move {
            if self.fail_edits.load(Ordering::SeqCst) {
                return Err(PartnerError::Channel(
                    "mock simulated edit_message failure".to_string(),
                ));
            }
            self.edits
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push((msg_id, text));
            Ok(())
        })
    }
}

/// Factory for `MockAdapter`, supporting pre-bound instances for deterministic test injection.
#[derive(Default)]
pub struct MockAdapterFactory {
    prebound: Arc<Mutex<HashMap<String, Arc<MockAdapter>>>>,
}

impl MockAdapterFactory {
    pub fn new() -> Self {
        Self::default()
    }

    /// Pre-register an existing `MockAdapter` instance so `ChannelRegistry` returns it when
    /// building a matching `account_id`.
    pub fn bind(&self, adapter: Arc<MockAdapter>) {
        self.prebound
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(adapter.account_id().to_string(), adapter);
    }
}

impl AdapterFactory for MockAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "mock"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        if let Some(existing) = self
            .prebound
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&config.account_id)
            .cloned()
        {
            return Ok(existing);
        }
        Ok(Arc::new(MockAdapter::new(&config.account_id)))
    }
}
