//! Unified `ChannelSupervisor` lifecycle manager (`Phase 1`).
//!
//! Supervises all enabled channel adapters for each Partner with:
//! - Unified `MessageBus` (bounded queue + LRU dedup + per-sender rate limit + dead-letter log)
//! - Exponential backoff reconnection for long-lived polling/WebSocket adapters
//! - Graceful `CancellationToken` shutdown
//! - Live per-channel `ChannelHealth` metrics snapshots

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio_util::sync::CancellationToken;

use crate::PartnerError;
use crate::adapter::{AdapterContext, ChannelAdapter};
use crate::bus::{DeadLetterEntry, MessageBus, PublishOutcome};
use crate::protocol::{
    ChannelAccountConfig, ChannelConnectionState, ChannelHealth, InboundMessage, MessageReceipt,
    OutboundMessage, OutboundReply, now_unix_secs,
};
use crate::registry::ChannelRegistry;
use crate::router::{
    OrchestratorCallback, StreamingResponseRouter, is_sender_allowed, parse_builtin_command,
};

/// Reconnect backoff and outbound retry tuning parameters.
#[derive(Debug, Clone, Copy)]
pub struct SupervisorTuning {
    pub reconnect_initial_ms: u64,
    pub reconnect_max_ms: u64,
    pub healthy_reset_ms: u64,
    pub outbound_max_retries: u32,
    pub outbound_retry_base_ms: u64,
}

impl Default for SupervisorTuning {
    fn default() -> Self {
        Self {
            reconnect_initial_ms: 1_000,
            reconnect_max_ms: 30_000,
            healthy_reset_ms: 15_000,
            outbound_max_retries: 3,
            outbound_retry_base_ms: 250,
        }
    }
}

/// Live supervisor status snapshot for a single Partner.
#[derive(Debug, Clone, Serialize)]
pub struct PartnerSupervisorSnapshot {
    pub partner_id: String,
    pub running: bool,
    pub messages_processed: u64,
    pub dead_letter_count: usize,
    pub channels: HashMap<String, ChannelHealth>,
}

struct RunningPartnerRuntime {
    cancel: CancellationToken,
    bus: MessageBus,
    adapters: HashMap<String, Arc<dyn ChannelAdapter>>,
    health_map: HashMap<String, Arc<RwLock<ChannelHealth>>>,
    messages_processed: Arc<AtomicU64>,
    enabled_channels: Vec<String>,
}

/// Process-wide supervisor managing all active Partner channel runtimes.
pub struct ChannelSupervisor {
    registry: Arc<ChannelRegistry>,
    tuning: SupervisorTuning,
    active: Arc<Mutex<HashMap<String, RunningPartnerRuntime>>>,
    /// Partner-scoped webhook admission buses for partners receiving webhooks before `/start`.
    fallback_buses: Arc<Mutex<HashMap<String, MessageBus>>>,
}

impl ChannelSupervisor {
    pub fn new(registry: ChannelRegistry) -> Self {
        Self::with_tuning(registry, SupervisorTuning::default())
    }

    pub fn with_defaults() -> Self {
        Self::new(ChannelRegistry::with_defaults())
    }

    pub fn with_tuning(registry: ChannelRegistry, tuning: SupervisorTuning) -> Self {
        Self {
            registry: Arc::new(registry),
            tuning,
            active: Arc::new(Mutex::new(HashMap::new())),
            fallback_buses: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn registry(&self) -> &ChannelRegistry {
        &self.registry
    }

    /// Start (or restart) all enabled channel adapters for `partner_id`.
    ///
    /// Returns the list of enabled channel names registered under the supervisor.
    pub fn start_partner(
        &self,
        partner_id: String,
        configs: Vec<ChannelAccountConfig>,
        orchestrator: Arc<dyn OrchestratorCallback>,
    ) -> Vec<String> {
        self.stop_partner(&partner_id);

        let cancel = CancellationToken::new();
        let (bus, mut bus_rx) = MessageBus::with_defaults();
        let messages_processed = Arc::new(AtomicU64::new(0));

        let mut enabled_channels = Vec::new();
        let mut adapters: HashMap<String, Arc<dyn ChannelAdapter>> = HashMap::new();
        let mut allowlists: HashMap<String, Vec<String>> = HashMap::new();
        let mut health_map: HashMap<String, Arc<RwLock<ChannelHealth>>> = HashMap::new();

        for cfg in configs {
            let ch_key = cfg.channel_type.trim().to_ascii_lowercase();
            let health = Arc::new(RwLock::new(ChannelHealth::new(
                &ch_key,
                &cfg.account_id,
                cfg.enabled,
            )));
            health_map.insert(ch_key.clone(), health.clone());

            if !cfg.enabled {
                continue;
            }
            enabled_channels.push(ch_key.clone());
            allowlists.insert(
                format!("{}:{}", ch_key, cfg.account_id),
                cfg.allow_from.clone(),
            );
            allowlists.insert(ch_key.clone(), cfg.allow_from.clone());

            match self.registry.build_adapter(&cfg) {
                Ok(Some(adapter)) => {
                    let route_key = format!("{}:{}", ch_key, adapter.account_id());
                    adapters.insert(route_key, adapter.clone());
                    adapters.insert(ch_key.clone(), adapter.clone());

                    if adapter.is_long_lived() {
                        let ctx = AdapterContext {
                            partner_id: partner_id.clone(),
                            account_id: adapter.account_id().to_string(),
                            cancel: cancel.clone(),
                            inbound_tx: bus.raw_sender(),
                            health: health.clone(),
                        };
                        let tuning = self.tuning;
                        tokio::spawn(async move {
                            supervise_adapter_loop(adapter, ctx, tuning).await;
                        });
                    } else if let Ok(mut h) = health.write() {
                        // Webhook / passive adapters are immediately ready once enabled.
                        h.connected = true;
                        h.state = ChannelConnectionState::Connected;
                    }
                }
                Ok(None) => {
                    // Enabled channel without a registered runtime factory yet (e.g. Phase 2/3 webhook
                    // channels such as Slack/Feishu still handled by HTTP webhook routes).
                    if let Ok(mut h) = health.write() {
                        h.connected = true;
                        h.state = ChannelConnectionState::Connected;
                    }
                }
                Err(err) => {
                    if let Ok(mut h) = health.write() {
                        h.connected = false;
                        h.state = ChannelConnectionState::Error;
                        h.last_error = Some(err.to_string());
                    }
                }
            }
        }

        // Spawn unified inbound gateway consumer for this Partner.
        let consumer_cancel = cancel.clone();
        let consumer_bus = bus.clone();
        let consumer_adapters = adapters.clone();
        let consumer_health = health_map.clone();
        let consumer_counter = messages_processed.clone();
        let consumer_tuning = self.tuning;
        let consumer_pid = partner_id.clone();

        tokio::spawn(async move {
            loop {
                let maybe_msg = tokio::select! {
                    () = consumer_cancel.cancelled() => break,
                    m = bus_rx.recv() => m,
                };
                let Some(msg) = maybe_msg else {
                    break;
                };

                // 1. Unified deduplication + per-sender rate limiting.
                if consumer_bus.admit(&msg) != PublishOutcome::Accepted {
                    continue;
                }

                // 2. Allowlist enforcement.
                let acc_key = format!("{}:{}", msg.channel_id, msg.account_id);
                let allowed = allowlists
                    .get(&acc_key)
                    .or_else(|| allowlists.get(&msg.channel_id))
                    .map(|list| is_sender_allowed(list, &msg.sender_id))
                    .unwrap_or(true);
                if !allowed {
                    continue;
                }

                // 3. Health observability update.
                let ch_health = consumer_health.get(&msg.channel_id).cloned();
                if let Some(ref h_lock) = ch_health
                    && let Ok(mut h) = h_lock.write()
                {
                    h.inbound_count += 1;
                    h.last_event_at = Some(now_unix_secs());
                }

                // 4. Built-in command interception or LLM orchestrator invocation.
                let rich_reply = if let Some(cmd) = parse_builtin_command(&msg.text()) {
                    let cmd_text = match orchestrator.handle_command(cmd, &msg).await {
                        Some(custom) => custom,
                        None => {
                            cmd.default_reply(&consumer_pid, &msg.session_key(), &msg.channel_id)
                        }
                    };
                    OutboundReply::text(cmd_text)
                } else {
                    match orchestrator.handle_inbound_rich(msg.clone()).await {
                        Ok(reply) => reply,
                        Err(err) => {
                            if let Some(ref h_lock) = ch_health
                                && let Ok(mut h) = h_lock.write()
                            {
                                h.last_error = Some(err.to_string());
                            }
                            continue;
                        }
                    }
                };
                let reply = rich_reply.text.clone();

                // 5. Outbound routing via adapter with chunking, retry backoff, and dead-letter capture.
                if let Some(adapter) = consumer_adapters
                    .get(&acc_key)
                    .or_else(|| consumer_adapters.get(&msg.channel_id))
                {
                    let reply_to = if adapter.capabilities().reply_message
                        && !msg.message_id.trim().is_empty()
                    {
                        Some(msg.message_id.clone())
                    } else {
                        None
                    };
                    match StreamingResponseRouter::deliver_text(
                        adapter,
                        &msg.conversation_id,
                        reply_to,
                        msg.thread_id.clone(),
                        &reply,
                        consumer_tuning.outbound_max_retries,
                        consumer_tuning.outbound_retry_base_ms,
                    )
                    .await
                    {
                        Ok(_) => {
                            if let Some(ref h_lock) = ch_health
                                && let Ok(mut h) = h_lock.write()
                            {
                                h.outbound_ok += 1;
                                h.last_event_at = Some(now_unix_secs());
                            }
                        }
                        Err((attempts, err)) => {
                            if let Some(ref h_lock) = ch_health
                                && let Ok(mut h) = h_lock.write()
                            {
                                h.outbound_err += 1;
                                h.last_error = Some(err.to_string());
                            }
                            consumer_bus.record_dead_letter(DeadLetterEntry {
                                timestamp: now_unix_secs(),
                                partner_id: consumer_pid.clone(),
                                channel_id: msg.channel_id.clone(),
                                account_id: msg.account_id.clone(),
                                conversation_id: msg.conversation_id.clone(),
                                attempts,
                                error: err.to_string(),
                                text_preview: reply.chars().take(160).collect(),
                            });
                        }
                    }

                    // 5b. Best-effort delivery of any additional outbound attachments (e.g. TTS voice note).
                    for att in rich_reply.attachments {
                        let mut out_att = OutboundMessage::from_attachment(
                            adapter.channel_type(),
                            adapter.account_id(),
                            &msg.conversation_id,
                            att,
                        );
                        out_att.thread_id = msg.thread_id.clone();
                        match adapter.send(out_att).await {
                            Ok(_) => {
                                if let Some(ref h_lock) = ch_health
                                    && let Ok(mut h) = h_lock.write()
                                {
                                    h.outbound_ok += 1;
                                    h.last_event_at = Some(now_unix_secs());
                                }
                            }
                            Err(err) => {
                                if let Some(ref h_lock) = ch_health
                                    && let Ok(mut h) = h_lock.write()
                                {
                                    h.last_error = Some(format!("attachment send degraded: {err}"));
                                }
                            }
                        }
                    }
                }

                // 6. Persist history & increment live counter.
                orchestrator.on_turn_completed(&msg, &reply).await;
                consumer_counter.fetch_add(1, Ordering::Relaxed);
            }
        });

        let mut map = self.active.lock().unwrap_or_else(|e| e.into_inner());
        map.insert(
            partner_id,
            RunningPartnerRuntime {
                cancel,
                bus,
                adapters,
                health_map,
                messages_processed,
                enabled_channels: enabled_channels.clone(),
            },
        );
        enabled_channels
    }

    /// Gracefully stop all channel tasks for `partner_id` and return the count of enabled channels stopped.
    pub fn stop_partner(&self, partner_id: &str) -> usize {
        let removed = {
            let mut map = self.active.lock().unwrap_or_else(|e| e.into_inner());
            map.remove(partner_id)
        };
        if let Some(rt) = removed {
            rt.cancel.cancel();
            for h_lock in rt.health_map.values() {
                if let Ok(mut h) = h_lock.write() {
                    h.connected = false;
                    if h.enabled {
                        h.state = ChannelConnectionState::Stopped;
                    }
                }
            }
            rt.enabled_channels.len()
        } else {
            0
        }
    }

    pub fn is_running(&self, partner_id: &str) -> bool {
        let map = self.active.lock().unwrap_or_else(|e| e.into_inner());
        map.get(partner_id)
            .is_some_and(|rt| !rt.cancel.is_cancelled())
    }

    /// Snapshot live health & metrics for `partner_id`.
    pub fn status_snapshot(&self, partner_id: &str) -> Option<PartnerSupervisorSnapshot> {
        let map = self.active.lock().unwrap_or_else(|e| e.into_inner());
        let rt = map.get(partner_id)?;
        let channels = rt
            .health_map
            .iter()
            .map(|(k, lock)| {
                let val = lock
                    .read()
                    .map(|h| h.clone())
                    .unwrap_or_else(|e| e.into_inner().clone());
                (k.clone(), val)
            })
            .collect();
        Some(PartnerSupervisorSnapshot {
            partner_id: partner_id.to_string(),
            running: !rt.cancel.is_cancelled(),
            messages_processed: rt.messages_processed.load(Ordering::Relaxed),
            dead_letter_count: rt.bus.dead_letter_count(),
            channels,
        })
    }

    /// Retrieve a running adapter instance by channel type (or `channel:account`).
    pub fn get_adapter(
        &self,
        partner_id: &str,
        channel_key: &str,
    ) -> Option<Arc<dyn ChannelAdapter>> {
        let map = self.active.lock().unwrap_or_else(|e| e.into_inner());
        let rt = map.get(partner_id)?;
        rt.adapters.get(channel_key).cloned()
    }

    /// Proactively deliver an `OutboundMessage` through a running partner's active adapter
    /// (used for async KB indexing completion notices, scheduled study reminders, etc.).
    pub async fn send_outbound(
        &self,
        partner_id: &str,
        message: OutboundMessage,
    ) -> Result<MessageReceipt, PartnerError> {
        let (adapter, health_lock) = {
            let map = self.active.lock().unwrap_or_else(|e| e.into_inner());
            let rt = map.get(partner_id).ok_or_else(|| {
                PartnerError::Channel(format!("Partner `{partner_id}` supervisor is not running"))
            })?;
            let acc_key = format!("{}:{}", message.channel_id, message.account_id);
            let adapter = rt
                .adapters
                .get(&acc_key)
                .or_else(|| rt.adapters.get(&message.channel_id))
                .cloned()
                .ok_or_else(|| {
                    PartnerError::Channel(format!(
                        "Channel `{}` is not active for partner `{partner_id}`",
                        message.channel_id
                    ))
                })?;
            let health = rt.health_map.get(&message.channel_id).cloned();
            (adapter, health)
        };

        let res = adapter.send(message).await;
        if let Some(h_lock) = health_lock
            && let Ok(mut h) = h_lock.write()
        {
            match &res {
                Ok(_) => {
                    h.outbound_ok += 1;
                    h.last_event_at = Some(now_unix_secs());
                }
                Err(err) => {
                    h.outbound_err += 1;
                    h.last_error = Some(err.to_string());
                }
            }
        }
        res
    }

    /// Inspect dead-letter records for a running partner.
    pub fn dead_letters(&self, partner_id: &str) -> Vec<DeadLetterEntry> {
        let map = self.active.lock().unwrap_or_else(|e| e.into_inner());
        map.get(partner_id)
            .map(|rt| rt.bus.dead_letters())
            .unwrap_or_default()
    }

    /// Run deduplication + per-sender rate limiting for synchronous HTTP webhook intake,
    /// reusing the live partner bus when running or a partner-scoped fallback bus otherwise.
    pub fn admit_webhook(&self, partner_id: &str, msg: &InboundMessage) -> PublishOutcome {
        {
            let map = self.active.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(rt) = map.get(partner_id) {
                return rt.bus.admit(msg);
            }
        }
        let mut fallback = self
            .fallback_buses
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let bus = fallback
            .entry(partner_id.to_string())
            .or_insert_with(|| MessageBus::with_defaults().0);
        bus.admit(msg)
    }

    /// Record a webhook turn into live supervisor counters/health if the partner is active.
    pub fn record_webhook_metrics(&self, partner_id: &str, channel_id: &str, outbound_ok: bool) {
        let map = self.active.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(rt) = map.get(partner_id) {
            rt.messages_processed.fetch_add(1, Ordering::Relaxed);
            if let Some(h_lock) = rt.health_map.get(channel_id)
                && let Ok(mut h) = h_lock.write()
            {
                h.inbound_count += 1;
                if outbound_ok {
                    h.outbound_ok += 1;
                }
                h.last_event_at = Some(now_unix_secs());
            }
        }
    }
}

/// Supervise a long-lived adapter with exponential backoff reconnection until cancelled.
async fn supervise_adapter_loop(
    adapter: Arc<dyn ChannelAdapter>,
    ctx: AdapterContext,
    tuning: SupervisorTuning,
) {
    let mut delay_ms = tuning.reconnect_initial_ms.max(10);
    let max_ms = tuning.reconnect_max_ms.max(delay_ms);

    loop {
        if ctx.cancel.is_cancelled() {
            break;
        }
        let started = Instant::now();
        match adapter.run(ctx.clone()).await {
            Ok(()) => {
                if ctx.cancel.is_cancelled() {
                    break;
                }
                // Clean unexpected exit before cancellation: treat as disconnect and reconnect.
                if started.elapsed() >= Duration::from_millis(tuning.healthy_reset_ms) {
                    delay_ms = tuning.reconnect_initial_ms.max(10);
                }
                ctx.mark_reconnecting("adapter loop exited unexpectedly");
            }
            Err(err) => {
                if ctx.cancel.is_cancelled() {
                    break;
                }
                if started.elapsed() >= Duration::from_millis(tuning.healthy_reset_ms) {
                    delay_ms = tuning.reconnect_initial_ms.max(10);
                }
                ctx.mark_reconnecting(err.to_string());
            }
        }

        tokio::select! {
            () = ctx.cancel.cancelled() => break,
            () = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
        }
        delay_ms = delay_ms.saturating_mul(2).min(max_ms);
    }

    ctx.mark_stopped();
}
