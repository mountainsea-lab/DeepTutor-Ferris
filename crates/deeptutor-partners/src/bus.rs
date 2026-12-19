//! Unified `MessageBus` with bounded LRU deduplication, per-sender rate limiting,
//! and dead-letter tracking (`Phase 1`).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::protocol::{InboundMessage, now_unix_secs};

/// Outcome of publishing an inbound event onto `MessageBus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishOutcome {
    Accepted,
    Duplicate,
    RateLimited,
    QueueFull,
    Closed,
}

/// Bounded TTL + FIFO/LRU deduplication cache preventing platform webhook/poll replays.
#[derive(Debug)]
pub struct DeduplicationCache {
    max_entries: usize,
    ttl: Duration,
    seen: HashMap<String, Instant>,
    order: VecDeque<(String, Instant)>,
}

impl DeduplicationCache {
    pub fn new(max_entries: usize, ttl: Duration) -> Self {
        Self {
            max_entries: max_entries.max(16),
            ttl,
            seen: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    fn evict_expired(&mut self, now: Instant) {
        while let Some((front_key, ts)) = self.order.front() {
            if now.duration_since(*ts) > self.ttl || self.seen.len() > self.max_entries {
                let (k, old_ts) = self.order.pop_front().expect("front exists");
                if self.seen.get(&k).copied() == Some(old_ts) {
                    self.seen.remove(&k);
                }
            } else {
                let _ = front_key;
                break;
            }
        }
    }

    /// Returns `true` if `key` is new (and records it); `false` if already seen within TTL.
    pub fn check_and_insert(&mut self, key: &str) -> bool {
        if key.trim().is_empty() {
            return true;
        }
        let now = Instant::now();
        self.evict_expired(now);
        if let Some(prev) = self.seen.get(key)
            && now.duration_since(*prev) <= self.ttl
        {
            return false;
        }
        let owned = key.to_string();
        self.seen.insert(owned.clone(), now);
        self.order.push_back((owned, now));
        self.evict_expired(now);
        true
    }

    pub fn len(&self) -> usize {
        self.seen.len()
    }

    pub fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }
}

/// Simple per-sender sliding-window rate limiter protecting the Agent Runtime from bursts.
#[derive(Debug)]
pub struct SenderRateLimiter {
    max_messages: usize,
    window: Duration,
    buckets: HashMap<String, VecDeque<Instant>>,
}

impl SenderRateLimiter {
    pub fn new(max_messages: usize, window: Duration) -> Self {
        Self {
            max_messages: max_messages.max(1),
            window,
            buckets: HashMap::new(),
        }
    }

    /// Returns `true` if allowed, `false` if the sender exceeded the sliding window limit.
    pub fn allow(&mut self, sender_key: &str) -> bool {
        let now = Instant::now();
        let bucket = self.buckets.entry(sender_key.to_string()).or_default();
        while let Some(front) = bucket.front() {
            if now.duration_since(*front) > self.window {
                bucket.pop_front();
            } else {
                break;
            }
        }
        if bucket.len() >= self.max_messages {
            return false;
        }
        bucket.push_back(now);
        // Prevent unbounded sender map growth under adversarial random sender IDs.
        if self.buckets.len() > 4096 {
            self.buckets.retain(|_, q| {
                q.back()
                    .is_some_and(|t| now.duration_since(*t) <= self.window)
            });
        }
        true
    }
}

/// Dead-letter record when outbound delivery exhausts retries.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeadLetterEntry {
    pub timestamp: i64,
    pub partner_id: String,
    pub channel_id: String,
    pub account_id: String,
    pub conversation_id: String,
    pub attempts: u32,
    pub error: String,
    pub text_preview: String,
}

/// Unified inbound bus shared by all adapters belonging to a Partner.
#[derive(Clone)]
pub struct MessageBus {
    tx: mpsc::Sender<InboundMessage>,
    dedup: Arc<Mutex<DeduplicationCache>>,
    rate_limiter: Arc<Mutex<SenderRateLimiter>>,
    dead_letters: Arc<Mutex<VecDeque<DeadLetterEntry>>>,
    max_dead_letters: usize,
}

impl MessageBus {
    /// Construct a `MessageBus` and its paired inbound receiver.
    pub fn new(
        capacity: usize,
        dedup_capacity: usize,
        dedup_ttl: Duration,
        rate_limit_max: usize,
        rate_limit_window: Duration,
    ) -> (Self, mpsc::Receiver<InboundMessage>) {
        let (tx, rx) = mpsc::channel(capacity.max(16));
        (
            Self {
                tx,
                dedup: Arc::new(Mutex::new(DeduplicationCache::new(
                    dedup_capacity,
                    dedup_ttl,
                ))),
                rate_limiter: Arc::new(Mutex::new(SenderRateLimiter::new(
                    rate_limit_max,
                    rate_limit_window,
                ))),
                dead_letters: Arc::new(Mutex::new(VecDeque::new())),
                max_dead_letters: 128,
            },
            rx,
        )
    }

    /// Production defaults: 256 queue depth, 4096 dedup entries (10m TTL), 30 msgs/min per sender.
    pub fn with_defaults() -> (Self, mpsc::Receiver<InboundMessage>) {
        Self::new(
            256,
            4096,
            Duration::from_secs(600),
            30,
            Duration::from_secs(60),
        )
    }

    pub fn raw_sender(&self) -> mpsc::Sender<InboundMessage> {
        self.tx.clone()
    }

    /// Check deduplication and rate limiting for an inbound message without enqueuing.
    pub fn admit(&self, msg: &InboundMessage) -> PublishOutcome {
        if !msg.message_id.trim().is_empty() {
            let mut dedup = self.dedup.lock().unwrap_or_else(|e| e.into_inner());
            if !dedup.check_and_insert(&msg.dedup_key()) {
                return PublishOutcome::Duplicate;
            }
        }
        let sender_key = format!("{}|{}|{}", msg.channel_id, msg.account_id, msg.sender_id);
        let mut rl = self.rate_limiter.lock().unwrap_or_else(|e| e.into_inner());
        if !rl.allow(&sender_key) {
            return PublishOutcome::RateLimited;
        }
        PublishOutcome::Accepted
    }

    /// Admit and asynchronously enqueue an inbound message.
    pub async fn publish(&self, msg: InboundMessage) -> PublishOutcome {
        let check = self.admit(&msg);
        if check != PublishOutcome::Accepted {
            return check;
        }
        match self.tx.send(msg).await {
            Ok(()) => PublishOutcome::Accepted,
            Err(_) => PublishOutcome::Closed,
        }
    }

    /// Non-blocking publish suitable for webhook fast-path ACK.
    pub fn try_publish(&self, msg: InboundMessage) -> PublishOutcome {
        let check = self.admit(&msg);
        if check != PublishOutcome::Accepted {
            return check;
        }
        match self.tx.try_send(msg) {
            Ok(()) => PublishOutcome::Accepted,
            Err(mpsc::error::TrySendError::Full(_)) => PublishOutcome::QueueFull,
            Err(mpsc::error::TrySendError::Closed(_)) => PublishOutcome::Closed,
        }
    }

    pub fn record_dead_letter(&self, mut entry: DeadLetterEntry) {
        if entry.timestamp == 0 {
            entry.timestamp = now_unix_secs();
        }
        entry.text_preview = entry.text_preview.chars().take(160).collect();
        let mut dl = self.dead_letters.lock().unwrap_or_else(|e| e.into_inner());
        if dl.len() >= self.max_dead_letters {
            dl.pop_front();
        }
        dl.push_back(entry);
    }

    pub fn dead_letters(&self) -> Vec<DeadLetterEntry> {
        self.dead_letters
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .iter()
            .cloned()
            .collect()
    }

    pub fn dead_letter_count(&self) -> usize {
        self.dead_letters
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }
}
