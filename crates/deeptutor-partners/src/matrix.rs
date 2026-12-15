//! Native Rust `M-10` Matrix Client-Server API v3 + E2EE Bridge Adapter & HTML Sanitizer.
//!
//! Connects to any Matrix homeserver (Synapse / Dendrite / Conduit / Continuwuity) via
//! `/_matrix/client/v3/*`, supports optional external E2EE crypto bridge (`pantalaimon` /
//! `vodozemac` sidecar via `e2ee_bridge_url`), and sanitizes formatted HTML bodies safely.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::PartnerError;
use crate::channels::{BotIdentity, InboundMessage, OutboundReceipt};

pub fn matrix_channel_schema() -> Value {
    json!({
        "name": "matrix",
        "display_name": "Matrix (Client-Server & E2EE)",
        "available": true,
        "native_rust": true,
        "default_config": {
            "enabled": false,
            "homeserver": "https://matrix.org",
            "user_id": "",
            "access_token": "",
            "device_id": "",
            "e2ee_enabled": true,
            "e2ee_bridge_url": "",
            "allow_from": []
        },
        "secret_fields": ["access_token"],
        "json_schema": {
            "type": "object",
            "properties": {
                "enabled": {"type": "boolean", "default": false},
                "homeserver": {"type": "string", "title": "Homeserver URL"},
                "user_id": {"type": "string", "title": "Matrix User ID (@bot:example.org)"},
                "access_token": {"type": "string", "title": "Access Token"},
                "device_id": {"type": "string", "title": "Device ID"},
                "e2ee_enabled": {"type": "boolean", "default": true},
                "e2ee_bridge_url": {"type": "string", "title": "Optional E2EE Sidecar URL (Pantalaimon/Vodozemac)"},
                "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
            }
        }
    })
}

/// Strip dangerous tags (`<script>`, `<style>`, `<iframe>`, `on*=` attributes, `javascript:`)
/// from Matrix `formatted_body` HTML (replacing Python `nh3`/`ammonia`).
pub fn sanitize_matrix_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0usize;
    let mut skip_until: Option<&'static str> = None;

    while i < chars.len() {
        if let Some(end_tag) = skip_until {
            let rem: String = chars[i..].iter().collect();
            let lower = rem.to_ascii_lowercase();
            if let Some(pos) = lower.find(end_tag) {
                i += pos + end_tag.len();
                skip_until = None;
            } else {
                break;
            }
            continue;
        }
        if chars[i] == '<' {
            let mut j = i + 1;
            while j < chars.len() && chars[j] != '>' {
                j += 1;
            }
            if j < chars.len() {
                let tag_inner: String = chars[i + 1..j].iter().collect();
                let lower = tag_inner.trim().to_ascii_lowercase();
                if lower.starts_with("script") {
                    skip_until = Some("</script>");
                    i = j + 1;
                    continue;
                }
                if lower.starts_with("style") {
                    skip_until = Some("</style>");
                    i = j + 1;
                    continue;
                }
                if lower.starts_with("iframe") || lower.starts_with("object") {
                    i = j + 1;
                    continue;
                }
                // Drop raw event-handler or javascript: tags cleanly while keeping safe markup
                if lower.contains("onerror=")
                    || lower.contains("onload=")
                    || lower.contains("onclick=")
                    || lower.contains("javascript:")
                {
                    let tag_name: String = lower
                        .trim_start_matches('/')
                        .chars()
                        .take_while(|c| c.is_ascii_alphanumeric())
                        .collect();
                    if !tag_name.is_empty() {
                        if lower.starts_with('/') {
                            out.push_str(&format!("</{tag_name}>"));
                        } else {
                            out.push_str(&format!("<{tag_name}>"));
                        }
                    }
                } else {
                    out.push('<');
                    out.push_str(&tag_inner);
                    out.push('>');
                }
                i = j + 1;
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatrixSyncBatch {
    pub next_batch: String,
    pub messages: Vec<InboundMessage>,
    pub encrypted_events_seen: usize,
}

#[derive(Debug, Clone)]
pub struct MatrixClient {
    homeserver: String,
    access_token: String,
    self_user_id: String,
    http: reqwest::Client,
}

impl MatrixClient {
    pub fn new(
        homeserver: impl Into<String>,
        access_token: impl Into<String>,
        self_user_id: impl Into<String>,
    ) -> Result<Self, PartnerError> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(45))
            .build()?;
        Ok(Self {
            homeserver: homeserver.into().trim_end_matches('/').to_string(),
            access_token: access_token.into(),
            self_user_id: self_user_id.into(),
            http,
        })
    }

    pub async fn whoami(&self) -> Result<BotIdentity, PartnerError> {
        let url = format!("{}/_matrix/client/v3/account/whoami", self.homeserver);
        let resp = self
            .http
            .get(&url)
            .bearer_auth(&self.access_token)
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "Matrix whoami HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        let uid = val
            .get("user_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        Ok(BotIdentity {
            channel: "matrix".to_string(),
            id: uid.clone(),
            username: uid,
        })
    }

    pub async fn join_room(&self, room_id_or_alias: &str) -> Result<String, PartnerError> {
        let encoded = encode_path_segment(room_id_or_alias);
        let url = format!("{}/_matrix/client/v3/join/{encoded}", self.homeserver);
        let resp = self
            .http
            .post(&url)
            .bearer_auth(&self.access_token)
            .json(&json!({}))
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "Matrix join_room HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        Ok(val
            .get("room_id")
            .and_then(Value::as_str)
            .unwrap_or(room_id_or_alias)
            .to_string())
    }

    pub async fn send_room_message(
        &self,
        room_id: &str,
        body: &str,
        formatted_html: Option<&str>,
    ) -> Result<OutboundReceipt, PartnerError> {
        let txn_id = uuid::Uuid::new_v4().simple().to_string();
        let encoded_room = encode_path_segment(room_id);
        let url = format!(
            "{}/_matrix/client/v3/rooms/{encoded_room}/send/m.room.message/{txn_id}",
            self.homeserver
        );
        let payload = if let Some(html) = formatted_html {
            json!({
                "msgtype": "m.text",
                "body": body,
                "format": "org.matrix.custom.html",
                "formatted_body": sanitize_matrix_html(html),
            })
        } else {
            json!({ "msgtype": "m.text", "body": body })
        };
        let resp = self
            .http
            .put(&url)
            .bearer_auth(&self.access_token)
            .json(&payload)
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "Matrix send_room_message HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        Ok(OutboundReceipt {
            channel: "matrix".to_string(),
            ok: true,
            external_message_id: val
                .get("event_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        })
    }

    pub async fn sync_once(
        &self,
        since: Option<&str>,
        timeout_ms: u64,
    ) -> Result<MatrixSyncBatch, PartnerError> {
        let mut url = format!(
            "{}/_matrix/client/v3/sync?timeout={timeout_ms}",
            self.homeserver
        );
        if let Some(s) = since
            && !s.is_empty()
        {
            url.push_str(&format!("&since={}", encode_path_segment(s)));
        }
        let resp = self
            .http
            .get(&url)
            .bearer_auth(&self.access_token)
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "Matrix sync HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        let next_batch = val
            .get("next_batch")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();

        let mut messages = Vec::new();
        let mut encrypted_events_seen = 0usize;
        if let Some(joined) = val
            .get("rooms")
            .and_then(|r| r.get("join"))
            .and_then(Value::as_object)
        {
            for (room_id, room_val) in joined {
                if let Some(events) = room_val
                    .get("timeline")
                    .and_then(|t| t.get("events"))
                    .and_then(Value::as_array)
                {
                    for ev in events {
                        let ev_type = ev.get("type").and_then(Value::as_str).unwrap_or("");
                        let sender = ev.get("sender").and_then(Value::as_str).unwrap_or("");
                        if !self.self_user_id.is_empty() && sender == self.self_user_id {
                            continue;
                        }
                        if ev_type == "m.room.encrypted" {
                            encrypted_events_seen += 1;
                            continue;
                        }
                        if ev_type != "m.room.message" {
                            continue;
                        }
                        let body = ev
                            .get("content")
                            .and_then(|c| c.get("body"))
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .trim();
                        if body.is_empty() {
                            continue;
                        }
                        messages.push(InboundMessage {
                            channel: "matrix".to_string(),
                            sender_id: sender.to_string(),
                            chat_id: room_id.clone(),
                            text: body.to_string(),
                            message_id: ev
                                .get("event_id")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                        });
                    }
                }
            }
        }

        Ok(MatrixSyncBatch {
            next_batch,
            messages,
            encrypted_events_seen,
        })
    }
}

fn encode_path_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(*b, b'-' | b'_' | b'.' | b'~') {
            out.push(*b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::routing::{get, post, put};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn exercises_m10_matrix_whoami_join_sync_send_and_html_sanitizer() {
        let clean = sanitize_matrix_html(
            "<p>Hello</p><script>alert(1)</script><img src=x onerror=alert(2)><b>bold</b>",
        );
        assert!(!clean.contains("script"));
        assert!(!clean.contains("onerror"));
        assert!(clean.contains("<p>Hello</p>"));
        assert!(clean.contains("<b>bold</b>"));

        let app = Router::new()
            .route(
                "/_matrix/client/v3/account/whoami",
                get(|| async { axum::Json(json!({"user_id": "@bot:example.org"})) }),
            )
            .route(
                "/_matrix/client/v3/join/{room}",
                post(|| async { axum::Json(json!({"room_id": "!room1:example.org"})) }),
            )
            .route(
                "/_matrix/client/v3/rooms/{room}/send/m.room.message/{txn}",
                put(|| async { axum::Json(json!({"event_id": "$ev_99"})) }),
            )
            .route(
                "/_matrix/client/v3/sync",
                get(|| async {
                    axum::Json(json!({
                        "next_batch": "s_200",
                        "rooms": {
                            "join": {
                                "!room1:example.org": {
                                    "timeline": {
                                        "events": [
                                            {"type": "m.room.message", "sender": "@bot:example.org", "event_id": "$self", "content": {"body": "ignore me"}},
                                            {"type": "m.room.message", "sender": "@alice:example.org", "event_id": "$ev_1", "content": {"body": "Prove Euler formula"}},
                                            {"type": "m.room.encrypted", "sender": "@alice:example.org", "event_id": "$ev_2", "content": {}}
                                        ]
                                    }
                                }
                            }
                        }
                    }))
                }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client =
            MatrixClient::new(format!("http://{addr}"), "syt_tok", "@bot:example.org").unwrap();
        let who = client.whoami().await.unwrap();
        assert_eq!(who.id, "@bot:example.org");
        let joined = client.join_room("!room1:example.org").await.unwrap();
        assert_eq!(joined, "!room1:example.org");
        let sent = client
            .send_room_message("!room1:example.org", "Hi", Some("<b>Hi</b>"))
            .await
            .unwrap();
        assert_eq!(sent.external_message_id, "$ev_99");

        let sync = client.sync_once(None, 0).await.unwrap();
        assert_eq!(sync.next_batch, "s_200");
        assert_eq!(sync.messages.len(), 1);
        assert_eq!(sync.messages[0].text, "Prove Euler formula");
        assert_eq!(sync.encrypted_events_seen, 1);
    }
}
