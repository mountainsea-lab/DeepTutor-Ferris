//! Durable per-turn `StreamBus` persisting every event to SQLite `turn_events`
//! and fanning out live to subscribed WebSocket clients over `tokio::sync::broadcast`.

use deeptutor_store::SqliteSessionStore;
use serde_json::Value;
use tokio::sync::broadcast;

use crate::protocol::{PROTOCOL_VERSION, StreamEvent, StreamEventType};

#[derive(Clone)]
pub struct StreamBus {
    store: SqliteSessionStore,
    session_id: String,
    turn_id: String,
    tx: broadcast::Sender<StreamEvent>,
}

impl StreamBus {
    pub fn new(
        store: SqliteSessionStore,
        session_id: impl Into<String>,
        turn_id: impl Into<String>,
    ) -> Self {
        let (tx, _) = broadcast::channel(512);
        Self {
            store,
            session_id: session_id.into(),
            turn_id: turn_id.into(),
            tx,
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<StreamEvent> {
        self.tx.subscribe()
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn turn_id(&self) -> &str {
        &self.turn_id
    }

    /// Persist event in SQLite `turn_events` (assigning monotonic `seq`) without broadcasting yet.
    pub async fn persist_only(
        &self,
        event_type: StreamEventType,
        source: impl Into<String>,
        stage: impl Into<String>,
        content: impl Into<String>,
        metadata: Value,
    ) -> Result<StreamEvent, String> {
        let store = self.store.clone();
        let turn_id = self.turn_id.clone();
        let session_id = self.session_id.clone();
        let source = source.into();
        let stage = stage.into();
        let content = content.into();
        let ev_type_str = event_type.as_str().to_string();
        let meta_clone = metadata.clone();

        let persisted = tokio::task::spawn_blocking(move || {
            store.append_turn_event(
                &turn_id,
                &ev_type_str,
                &source,
                &stage,
                &content,
                &meta_clone,
            )
        })
        .await
        .map_err(|e| format!("join error: {e}"))?
        .map_err(|e| format!("store error: {e}"))?;

        Ok(StreamEvent {
            event_type,
            source: persisted.source,
            stage: persisted.stage,
            content: persisted.content,
            metadata: persisted.metadata,
            session_id,
            turn_id: persisted.turn_id,
            seq: persisted.seq,
            timestamp: persisted.timestamp,
            protocol_version: PROTOCOL_VERSION.to_string(),
        })
    }

    /// Broadcast an already-persisted event to live subscribers.
    pub fn broadcast_event(&self, event: StreamEvent) {
        let _ = self.tx.send(event);
    }

    /// Persist event in SQLite `turn_events` (assigning monotonic `seq`) and broadcast live.
    pub async fn emit(
        &self,
        event_type: StreamEventType,
        source: impl Into<String>,
        stage: impl Into<String>,
        content: impl Into<String>,
        metadata: Value,
    ) -> Result<StreamEvent, String> {
        let event = self
            .persist_only(event_type, source, stage, content, metadata)
            .await?;
        self.broadcast_event(event.clone());
        Ok(event)
    }
}
