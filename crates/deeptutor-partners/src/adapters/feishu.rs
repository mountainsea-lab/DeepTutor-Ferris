//! Native Rust `FeishuAdapter` (`Phase 2.1`):
//! - Pure-Rust `pbbp2` Protobuf WebSocket long-connection client (zero `protoc` / C++ deps)
//! - Multi-part frame reassembly (`sum`/`seq`), Ping/Pong keepalive, and immediate Event ACK
//! - Cached `tenant_access_token` with automatic expiry refresh
//! - Interactive Markdown Card 2.0 delivery + `PATCH /open-apis/im/v1/messages/{id}` streaming edits
//! - Optional AES-256-CBC callback decryption (`encrypt_key`) & HTTP Webhook compatibility

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use aes::Aes256;
use base64::Engine as _;
use cbc::cipher::block_padding::Pkcs7;
use cbc::cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex as AsyncMutex;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter, WebhookOutcome};
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

type Aes256CbcDec = cbc::Decryptor<Aes256>;
type Aes256CbcEnc = cbc::Encryptor<Aes256>;

/// Feishu `pbbp2.Frame` method constants.
pub const FEISHU_METHOD_CONTROL: i32 = 0;
pub const FEISHU_METHOD_DATA: i32 = 1;

// ── Minimal Pure-Rust Protobuf `pbbp2` Wire Codec ────────────────────────

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FeishuWsHeader {
    pub key: String,
    pub value: String,
}

/// Official Lark/Feishu `pbbp2.Frame` protobuf message.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FeishuWsFrame {
    pub seq_id: u64,
    pub log_id: u64,
    pub service: i32,
    pub method: i32,
    pub headers: Vec<FeishuWsHeader>,
    pub payload_encoding: String,
    pub payload_type: String,
    pub payload: Vec<u8>,
    pub log_id_new: String,
}

impl FeishuWsFrame {
    pub fn header(&self, key: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|h| h.key == key)
            .map(|h| h.value.as_str())
    }

    pub fn set_header(&mut self, key: impl Into<String>, value: impl Into<String>) {
        let k = key.into();
        let v = value.into();
        if let Some(existing) = self.headers.iter_mut().find(|h| h.key == k) {
            existing.value = v;
        } else {
            self.headers.push(FeishuWsHeader { key: k, value: v });
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(64 + self.payload.len());
        if self.seq_id != 0 {
            pb_write_varint_field(&mut out, 1, self.seq_id);
        }
        if self.log_id != 0 {
            pb_write_varint_field(&mut out, 2, self.log_id);
        }
        if self.service != 0 {
            pb_write_varint_field(&mut out, 3, self.service as i64 as u64);
        }
        if self.method != 0 {
            pb_write_varint_field(&mut out, 4, self.method as i64 as u64);
        }
        for h in &self.headers {
            let mut hbuf = Vec::with_capacity(h.key.len() + h.value.len() + 8);
            if !h.key.is_empty() {
                pb_write_bytes_field(&mut hbuf, 1, h.key.as_bytes());
            }
            if !h.value.is_empty() {
                pb_write_bytes_field(&mut hbuf, 2, h.value.as_bytes());
            }
            pb_write_bytes_field(&mut out, 5, &hbuf);
        }
        if !self.payload_encoding.is_empty() {
            pb_write_bytes_field(&mut out, 6, self.payload_encoding.as_bytes());
        }
        if !self.payload_type.is_empty() {
            pb_write_bytes_field(&mut out, 7, self.payload_type.as_bytes());
        }
        if !self.payload.is_empty() {
            pb_write_bytes_field(&mut out, 8, &self.payload);
        }
        if !self.log_id_new.is_empty() {
            pb_write_bytes_field(&mut out, 9, self.log_id_new.as_bytes());
        }
        out
    }

    pub fn decode(mut buf: &[u8]) -> Result<Self, PartnerError> {
        let mut frame = Self::default();
        while !buf.is_empty() {
            let tag = pb_read_varint(&mut buf)?;
            let field_num = tag >> 3;
            let wire_type = (tag & 0x07) as u8;
            match (field_num, wire_type) {
                (1, 0) => frame.seq_id = pb_read_varint(&mut buf)?,
                (2, 0) => frame.log_id = pb_read_varint(&mut buf)?,
                (3, 0) => frame.service = pb_read_varint(&mut buf)? as i32,
                (4, 0) => frame.method = pb_read_varint(&mut buf)? as i32,
                (5, 2) => {
                    let slice = pb_read_bytes(&mut buf)?;
                    frame.headers.push(decode_header(slice)?);
                }
                (6, 2) => {
                    let slice = pb_read_bytes(&mut buf)?;
                    frame.payload_encoding = String::from_utf8_lossy(slice).into_owned();
                }
                (7, 2) => {
                    let slice = pb_read_bytes(&mut buf)?;
                    frame.payload_type = String::from_utf8_lossy(slice).into_owned();
                }
                (8, 2) => {
                    frame.payload = pb_read_bytes(&mut buf)?.to_vec();
                }
                (9, 2) => {
                    let slice = pb_read_bytes(&mut buf)?;
                    frame.log_id_new = String::from_utf8_lossy(slice).into_owned();
                }
                (_, wt) => pb_skip_field(&mut buf, wt)?,
            }
        }
        Ok(frame)
    }
}

fn decode_header(mut buf: &[u8]) -> Result<FeishuWsHeader, PartnerError> {
    let mut header = FeishuWsHeader::default();
    while !buf.is_empty() {
        let tag = pb_read_varint(&mut buf)?;
        let field_num = tag >> 3;
        let wire_type = (tag & 0x07) as u8;
        match (field_num, wire_type) {
            (1, 2) => {
                let s = pb_read_bytes(&mut buf)?;
                header.key = String::from_utf8_lossy(s).into_owned();
            }
            (2, 2) => {
                let s = pb_read_bytes(&mut buf)?;
                header.value = String::from_utf8_lossy(s).into_owned();
            }
            (_, wt) => pb_skip_field(&mut buf, wt)?,
        }
    }
    Ok(header)
}

fn pb_write_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        if v < 0x80 {
            out.push(v as u8);
            break;
        }
        out.push(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
}

fn pb_write_varint_field(out: &mut Vec<u8>, field_num: u64, val: u64) {
    pb_write_varint(out, field_num << 3);
    pb_write_varint(out, val);
}

fn pb_write_bytes_field(out: &mut Vec<u8>, field_num: u64, data: &[u8]) {
    pb_write_varint(out, (field_num << 3) | 2);
    pb_write_varint(out, data.len() as u64);
    out.extend_from_slice(data);
}

fn pb_read_varint(buf: &mut &[u8]) -> Result<u64, PartnerError> {
    let mut val = 0u64;
    let mut shift = 0u32;
    loop {
        if buf.is_empty() {
            return Err(PartnerError::Channel(
                "Feishu protobuf truncated varint".into(),
            ));
        }
        let b = buf[0];
        *buf = &buf[1..];
        val |= ((b & 0x7F) as u64) << shift;
        if (b & 0x80) == 0 {
            return Ok(val);
        }
        shift += 7;
        if shift >= 64 {
            return Err(PartnerError::Channel(
                "Feishu protobuf varint overflow".into(),
            ));
        }
    }
}

fn pb_read_bytes<'a>(buf: &mut &'a [u8]) -> Result<&'a [u8], PartnerError> {
    let len = pb_read_varint(buf)? as usize;
    if buf.len() < len {
        return Err(PartnerError::Channel(
            "Feishu protobuf length exceeds remaining buffer".into(),
        ));
    }
    let (head, tail) = buf.split_at(len);
    *buf = tail;
    Ok(head)
}

fn pb_skip_field(buf: &mut &[u8], wire_type: u8) -> Result<(), PartnerError> {
    match wire_type {
        0 => {
            let _ = pb_read_varint(buf)?;
        }
        1 => {
            if buf.len() < 8 {
                return Err(PartnerError::Channel(
                    "Feishu protobuf truncated 64-bit".into(),
                ));
            }
            *buf = &buf[8..];
        }
        2 => {
            let _ = pb_read_bytes(buf)?;
        }
        5 => {
            if buf.len() < 4 {
                return Err(PartnerError::Channel(
                    "Feishu protobuf truncated 32-bit".into(),
                ));
            }
            *buf = &buf[4..];
        }
        other => {
            return Err(PartnerError::Channel(format!(
                "Feishu protobuf unsupported wire type {other}"
            )));
        }
    }
    Ok(())
}

// ── Feishu Event AES-256-CBC Encryption / Decryption ─────────────────────

/// Decrypt a Feishu callback `"encrypt"` payload using `SHA256(encrypt_key)` and AES-256-CBC.
pub fn feishu_decrypt_event(
    encrypt_key: &str,
    encrypted_b64: &str,
) -> Result<String, PartnerError> {
    let raw = base64::engine::general_purpose::STANDARD
        .decode(encrypted_b64.trim())
        .map_err(|e| PartnerError::Channel(format!("Feishu encrypt base64 error: {e}")))?;
    if raw.len() < 32 {
        return Err(PartnerError::Channel(
            "Feishu encrypted payload too short".into(),
        ));
    }
    let key = Sha256::digest(encrypt_key.as_bytes());
    let (iv, ciphertext) = raw.split_at(16);
    let mut buf = ciphertext.to_vec();
    let decrypted = Aes256CbcDec::new_from_slices(&key, iv)
        .map_err(|e| PartnerError::Channel(format!("Feishu AES key/iv error: {e}")))?
        .decrypt_padded_mut::<Pkcs7>(&mut buf)
        .map_err(|_| PartnerError::Channel("Feishu AES-CBC decryption failed".into()))?;
    String::from_utf8(decrypted.to_vec())
        .map_err(|e| PartnerError::Channel(format!("Feishu decrypted payload invalid UTF-8: {e}")))
}

/// Encrypt a Feishu event JSON string using `SHA256(encrypt_key)` and AES-256-CBC (for tests & relays).
pub fn feishu_encrypt_event(encrypt_key: &str, plaintext: &str) -> Result<String, PartnerError> {
    let key = Sha256::digest(encrypt_key.as_bytes());
    let iv: [u8; 16] = rand::random();
    let pt = plaintext.as_bytes();
    let mut buf = vec![0u8; pt.len() + 16];
    buf[..pt.len()].copy_from_slice(pt);
    let cipher = Aes256CbcEnc::new_from_slices(&key, &iv)
        .map_err(|e| PartnerError::Channel(format!("Feishu AES key/iv error: {e}")))?
        .encrypt_padded_mut::<Pkcs7>(&mut buf, pt.len())
        .map_err(|_| PartnerError::Channel("Feishu AES-CBC encryption failed".into()))?;
    let mut combined = Vec::with_capacity(16 + cipher.len());
    combined.extend_from_slice(&iv);
    combined.extend_from_slice(cipher);
    Ok(base64::engine::general_purpose::STANDARD.encode(combined))
}

// ── Feishu Content Extraction & Card 2.0 Builder ─────────────────────────

/// Build a Feishu Interactive Card 2.0 JSON string rendering Markdown content cleanly.
pub fn build_feishu_markdown_card(markdown: &str) -> String {
    json!({
        "schema": "2.0",
        "config": {
            "wide_screen_mode": true,
            "update_multi": true
        },
        "body": {
            "elements": [
                {
                    "tag": "markdown",
                    "content": markdown
                }
            ]
        }
    })
    .to_string()
}

fn strip_feishu_mentions(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if text[i..].starts_with("@_user_") {
            i += "@_user_".len();
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
            if i < bytes.len() && bytes[i] == b' ' {
                i += 1;
            }
            continue;
        }
        let ch = text[i..].chars().next().expect("valid utf-8 char");
        out.push(ch);
        i += ch.len_utf8();
    }
    out.trim().to_string()
}

fn extract_post_text(content: &Value) -> String {
    let root = content.get("post").unwrap_or(content);
    let block = if root.get("content").is_some() {
        Some(root)
    } else {
        ["zh_cn", "en_us", "ja_jp"]
            .iter()
            .find_map(|k| root.get(*k))
            .or_else(|| {
                root.as_object()
                    .and_then(|m| m.values().find(|v| v.is_object()))
            })
    };
    let Some(block) = block else {
        return String::new();
    };
    let mut parts = Vec::new();
    if let Some(title) = block.get("title").and_then(Value::as_str)
        && !title.trim().is_empty()
    {
        parts.push(title.trim().to_string());
    }
    if let Some(rows) = block.get("content").and_then(Value::as_array) {
        for row in rows {
            if let Some(elems) = row.as_array() {
                let mut line = String::new();
                for el in elems {
                    let tag = el.get("tag").and_then(Value::as_str).unwrap_or("");
                    match tag {
                        "text" | "a" => {
                            if let Some(t) = el.get("text").and_then(Value::as_str) {
                                line.push_str(t);
                            }
                        }
                        "at" => {
                            let name = el
                                .get("user_name")
                                .and_then(Value::as_str)
                                .unwrap_or("user");
                            line.push_str(&format!("@{name} "));
                        }
                        "img" => line.push_str("[image]"),
                        _ => {}
                    }
                }
                if !line.trim().is_empty() {
                    parts.push(line.trim().to_string());
                }
            }
        }
    }
    parts.join("\n")
}

fn extract_feishu_message_text(msg_type: &str, raw_content: &str) -> String {
    let parsed: Value = serde_json::from_str(raw_content).unwrap_or(Value::Null);
    match msg_type {
        "text" => {
            let t = parsed
                .get("text")
                .and_then(Value::as_str)
                .unwrap_or(raw_content);
            strip_feishu_mentions(t)
        }
        "post" => strip_feishu_mentions(&extract_post_text(&parsed)),
        "interactive" => {
            let mut parts = Vec::new();
            if let Some(title) = parsed
                .pointer("/header/title/content")
                .and_then(Value::as_str)
            {
                parts.push(title.to_string());
            }
            if let Some(elems) = parsed.get("elements").and_then(Value::as_array) {
                for el in elems {
                    if let Some(c) = el
                        .get("content")
                        .or_else(|| el.pointer("/text/content"))
                        .and_then(Value::as_str)
                    {
                        parts.push(c.to_string());
                    }
                }
            }
            parts.join("\n").trim().to_string()
        }
        "image" => "[image]".to_string(),
        "audio" => "[audio]".to_string(),
        "file" => {
            let name = parsed
                .get("file_name")
                .and_then(Value::as_str)
                .unwrap_or("file");
            format!("[file: {name}]")
        }
        _ => {
            if let Some(t) = parsed.get("text").and_then(Value::as_str) {
                strip_feishu_mentions(t)
            } else {
                raw_content.trim().to_string()
            }
        }
    }
}

// ── FeishuAdapter Implementation ─────────────────────────────────────────

pub struct FeishuAdapter {
    partner_id: String,
    account_id: String,
    app_id: String,
    app_secret: String,
    api_base: String,
    ws_url_override: String,
    encrypt_key: String,
    verification_token: String,
    use_card: bool,
    reply_in_thread: bool,
    ping_interval_secs: u64,
    http: reqwest::Client,
    token_cache: Arc<AsyncMutex<Option<(String, Instant)>>>,
}

impl FeishuAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let domain = config.str_field("domain");
        let default_base = if domain.eq_ignore_ascii_case("lark") {
            "https://open.larksuite.com"
        } else {
            "https://open.feishu.cn"
        };
        let api_base = {
            let custom = config.str_field("api_base");
            if custom.is_empty() {
                default_base.to_string()
            } else {
                custom.trim_end_matches('/').to_string()
            }
        };
        let use_card = config
            .raw
            .get("use_card")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let reply_in_thread = config
            .raw
            .get("reply_in_thread")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let ping_interval_secs = config
            .raw
            .get("ping_interval_secs")
            .and_then(Value::as_u64)
            .unwrap_or(120)
            .max(1);
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self {
            partner_id: config.partner_id.clone(),
            account_id: config.account_id.clone(),
            app_id: config.str_field("app_id"),
            app_secret: config.str_field("app_secret"),
            api_base,
            ws_url_override: config.str_field("ws_url"),
            encrypt_key: config.str_field("encrypt_key"),
            verification_token: config.str_field("verification_token"),
            use_card,
            reply_in_thread,
            ping_interval_secs,
            http,
            token_cache: Arc::new(AsyncMutex::new(None)),
        })
    }

    async fn get_tenant_token(&self) -> Result<String, PartnerError> {
        {
            let guard = self.token_cache.lock().await;
            if let Some((tok, exp)) = guard.as_ref()
                && Instant::now() < *exp
            {
                return Ok(tok.clone());
            }
        }
        let url = format!(
            "{}/open-apis/auth/v3/tenant_access_token/internal",
            self.api_base
        );
        let val: Value = self
            .http
            .post(&url)
            .json(&json!({
                "app_id": self.app_id,
                "app_secret": self.app_secret,
            }))
            .send()
            .await?
            .json()
            .await?;
        if val.get("code").and_then(Value::as_i64) != Some(0) {
            return Err(PartnerError::Channel(format!(
                "Feishu tenant_access_token error: {val}"
            )));
        }
        let token = val
            .get("tenant_access_token")
            .and_then(Value::as_str)
            .ok_or_else(|| PartnerError::Channel("Feishu missing tenant_access_token".into()))?
            .to_string();
        let expire_secs = val
            .get("expire")
            .and_then(Value::as_u64)
            .unwrap_or(7200)
            .saturating_sub(120)
            .max(60);
        *self.token_cache.lock().await = Some((
            token.clone(),
            Instant::now() + Duration::from_secs(expire_secs),
        ));
        Ok(token)
    }

    async fn fetch_ws_endpoint(&self) -> Result<(String, u64), PartnerError> {
        if !self.ws_url_override.is_empty() {
            return Ok((self.ws_url_override.clone(), self.ping_interval_secs));
        }
        let url = format!("{}/callback/ws/endpoint", self.api_base);
        let val: Value = self
            .http
            .post(&url)
            .header("locale", "zh")
            .json(&json!({
                "AppID": self.app_id,
                "AppSecret": self.app_secret,
            }))
            .send()
            .await?
            .json()
            .await?;
        if val.get("code").and_then(Value::as_i64) != Some(0) {
            return Err(PartnerError::Channel(format!(
                "Feishu callback/ws/endpoint error: {val}"
            )));
        }
        let ws_url = val
            .pointer("/data/URL")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| PartnerError::Channel(format!("Feishu WS URL missing: {val}")))?
            .to_string();
        let ping_secs = val
            .pointer("/data/ClientConfig/PingInterval")
            .and_then(Value::as_u64)
            .unwrap_or(self.ping_interval_secs)
            .max(5);
        Ok((ws_url, ping_secs))
    }

    fn parse_event_payload(
        &self,
        raw_payload: Value,
        partner_id: &str,
        verify_token: bool,
    ) -> Result<WebhookOutcome, PartnerError> {
        // Optional AES-256-CBC decryption when `"encrypt"` envelope is present.
        let payload = if let Some(enc) = raw_payload.get("encrypt").and_then(Value::as_str) {
            if self.encrypt_key.is_empty() {
                return Err(PartnerError::Channel(
                    "Feishu encrypted event received but encrypt_key is not configured".into(),
                ));
            }
            let plain = feishu_decrypt_event(&self.encrypt_key, enc)?;
            serde_json::from_str::<Value>(&plain).map_err(|e| {
                PartnerError::Channel(format!("Feishu decrypted JSON parse error: {e}"))
            })?
        } else {
            raw_payload
        };

        if verify_token && !self.verification_token.is_empty() {
            let got = payload
                .get("token")
                .or_else(|| payload.pointer("/header/token"))
                .and_then(Value::as_str)
                .unwrap_or("");
            if got != self.verification_token {
                return Err(PartnerError::Channel(
                    "Feishu verification token mismatch".into(),
                ));
            }
        }

        if payload.get("type").and_then(Value::as_str) == Some("url_verification") {
            let challenge = payload
                .get("challenge")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            return Ok(WebhookOutcome::Challenge(json!({ "challenge": challenge })));
        }

        let Some(ev) = payload.get("event") else {
            return Ok(WebhookOutcome::Ignored);
        };
        let Some(msg) = ev.get("message") else {
            return Ok(WebhookOutcome::Ignored);
        };
        // Ignore bot self-messages.
        if ev.pointer("/sender/sender_type").and_then(Value::as_str) == Some("app") {
            return Ok(WebhookOutcome::Ignored);
        }

        let msg_type = msg
            .get("message_type")
            .and_then(Value::as_str)
            .unwrap_or("text");
        let raw_content = msg.get("content").and_then(Value::as_str).unwrap_or("");
        let text = extract_feishu_message_text(msg_type, raw_content);
        if text.is_empty() {
            return Ok(WebhookOutcome::Ignored);
        }

        let sender_id = ev
            .pointer("/sender/sender_id/open_id")
            .or_else(|| ev.pointer("/sender/sender_id/user_id"))
            .or_else(|| ev.pointer("/sender/sender_id/union_id"))
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let chat_id = msg
            .get("chat_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let message_id = msg
            .get("message_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let chat_type = msg
            .get("chat_type")
            .and_then(Value::as_str)
            .unwrap_or("p2p");
        let is_group = chat_type != "p2p";
        let thread_id = msg
            .get("thread_id")
            .or_else(|| msg.get("root_id"))
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        Ok(WebhookOutcome::Message(Box::new(InboundMessage {
            channel_id: "feishu".to_string(),
            account_id: self.account_id.clone(),
            partner_id: partner_id.to_string(),
            sender_id,
            conversation_id: chat_id,
            thread_id,
            message_id,
            content: MessageContent::text(text),
            timestamp: now_unix_secs(),
            is_group,
            metadata: sanitize_metadata(json!({
                "chat_type": chat_type,
                "message_type": msg_type,
            })),
        })))
    }
}

fn extract_service_id_from_url(ws_url: &str) -> i32 {
    ws_url
        .split('?')
        .nth(1)
        .and_then(|q| {
            q.split('&').find_map(|kv| {
                let (k, v) = kv.split_once('=')?;
                if k == "service_id" {
                    v.parse::<i32>().ok()
                } else {
                    None
                }
            })
        })
        .unwrap_or(0)
}

impl ChannelAdapter for FeishuAdapter {
    fn channel_type(&self) -> &'static str {
        "feishu"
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
            max_text_len: 12_000,
            stream_edit_interval_ms: 400,
        }
    }

    fn is_long_lived(&self) -> bool {
        (!self.app_id.is_empty() && !self.app_secret.is_empty()) || !self.ws_url_override.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if !self.is_long_lived() {
                return Ok(());
            }
            let (ws_url, ping_secs) = self.fetch_ws_endpoint().await?;
            let service_id = extract_service_id_from_url(&ws_url);
            let (ws_stream, _) = tokio_tungstenite::connect_async(&ws_url)
                .await
                .map_err(|e| PartnerError::Channel(format!("Feishu WS connect error: {e}")))?;

            ctx.mark_connected();
            let (mut write, mut read) = ws_stream.split();
            let mut ping_ticker = tokio::time::interval(Duration::from_secs(ping_secs));
            // Consume immediate initial tick so first ping fires after `ping_secs`.
            ping_ticker.tick().await;
            let mut ping_seq = 1u64;
            let mut fragments: HashMap<String, Vec<Option<Vec<u8>>>> = HashMap::new();

            loop {
                tokio::select! {
                    () = ctx.cancel.cancelled() => {
                        let _ = write.send(WsMessage::Close(None)).await;
                        return Ok(());
                    }
                    _ = ping_ticker.tick() => {
                        let ping = FeishuWsFrame {
                            seq_id: ping_seq,
                            log_id: ping_seq,
                            service: service_id,
                            method: FEISHU_METHOD_CONTROL,
                            headers: vec![FeishuWsHeader {
                                key: "type".to_string(),
                                value: "ping".to_string(),
                            }],
                            ..Default::default()
                        };
                        ping_seq += 1;
                        write
                            .send(WsMessage::Binary(ping.encode().into()))
                            .await
                            .map_err(|e| PartnerError::Channel(format!("Feishu WS ping failed: {e}")))?;
                    }
                    maybe_msg = read.next() => {
                        let Some(ws_res) = maybe_msg else {
                            return Err(PartnerError::Channel("Feishu WS stream closed".into()));
                        };
                        let ws_msg = ws_res
                            .map_err(|e| PartnerError::Channel(format!("Feishu WS read error: {e}")))?;
                        match ws_msg {
                            WsMessage::Binary(bin) => {
                                let mut frame = FeishuWsFrame::decode(&bin)?;
                                ctx.touch_event();
                                if frame.method == FEISHU_METHOD_CONTROL {
                                    // Pong or server control frame; nothing to enqueue.
                                    continue;
                                }
                                if frame.method == FEISHU_METHOD_DATA {
                                    let started = Instant::now();
                                    let sum = frame
                                        .header("sum")
                                        .and_then(|s| s.parse::<usize>().ok())
                                        .unwrap_or(1);
                                    let seq = frame
                                        .header("seq")
                                        .and_then(|s| s.parse::<usize>().ok())
                                        .unwrap_or(0);
                                    let mid = frame
                                        .header("message_id")
                                        .unwrap_or("")
                                        .to_string();

                                    let assembled = if sum > 1 && !mid.is_empty() && seq < sum {
                                        let entry = fragments
                                            .entry(mid.clone())
                                            .or_insert_with(|| vec![None; sum]);
                                        if entry.len() == sum {
                                            entry[seq] = Some(frame.payload.clone());
                                        }
                                        if entry.iter().all(Option::is_some) {
                                            let parts = fragments.remove(&mid).unwrap_or_default();
                                            let mut joined = Vec::new();
                                            for p in parts.into_iter().flatten() {
                                                joined.extend_from_slice(&p);
                                            }
                                            Some(joined)
                                        } else {
                                            None
                                        }
                                    } else {
                                        Some(frame.payload.clone())
                                    };

                                    if let Some(full_bytes) = assembled
                                        && let Ok(val) = serde_json::from_slice::<Value>(&full_bytes)
                                        && let Ok(WebhookOutcome::Message(inbound)) =
                                            self.parse_event_payload(val, &ctx.partner_id, false)
                                        && ctx.inbound_tx.send(*inbound).await.is_err()
                                    {
                                        return Ok(());
                                    }

                                    // ACK frame immediately so Feishu does not redeliver the event.
                                    let rt_ms = started.elapsed().as_millis().to_string();
                                    frame.set_header("biz_rt", rt_ms);
                                    frame.payload = br#"{"code":200}"#.to_vec();
                                    write
                                        .send(WsMessage::Binary(frame.encode().into()))
                                        .await
                                        .map_err(|e| PartnerError::Channel(format!("Feishu WS ACK failed: {e}")))?;
                                }
                            }
                            WsMessage::Ping(p) => {
                                let _ = write.send(WsMessage::Pong(p)).await;
                            }
                            WsMessage::Close(_) => {
                                return Err(PartnerError::Channel("Feishu WS closed by server".into()));
                            }
                            _ => {}
                        }
                    }
                }
            }
        })
    }

    fn handle_webhook(
        &self,
        _headers: &HashMap<String, String>,
        _query: &HashMap<String, String>,
        body: &[u8],
    ) -> BoxFuture<'_, Result<WebhookOutcome, PartnerError>> {
        let body = body.to_vec();
        Box::pin(async move {
            let payload: Value = serde_json::from_slice(&body).unwrap_or(json!({}));
            self.parse_event_payload(payload, &self.partner_id, true)
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            let token = self.get_tenant_token().await?;
            let text = message.content.as_text();
            let (msg_type, content_json) = if self.use_card {
                ("interactive", build_feishu_markdown_card(&text))
            } else {
                ("text", json!({ "text": text }).to_string())
            };

            let val: Value = if let Some(reply_id) =
                message.reply_to.as_deref().filter(|s| !s.trim().is_empty())
            {
                let url = format!(
                    "{}/open-apis/im/v1/messages/{reply_id}/reply",
                    self.api_base
                );
                self.http
                    .post(&url)
                    .bearer_auth(&token)
                    .json(&json!({
                        "msg_type": msg_type,
                        "content": content_json,
                        "reply_in_thread": self.reply_in_thread && message.thread_id.is_some(),
                    }))
                    .send()
                    .await?
                    .json()
                    .await?
            } else {
                let url = format!(
                    "{}/open-apis/im/v1/messages?receive_id_type=chat_id",
                    self.api_base
                );
                self.http
                    .post(&url)
                    .bearer_auth(&token)
                    .json(&json!({
                        "receive_id": message.conversation_id,
                        "msg_type": msg_type,
                        "content": content_json,
                    }))
                    .send()
                    .await?
                    .json()
                    .await?
            };

            if val.get("code").and_then(Value::as_i64) != Some(0) {
                return Err(PartnerError::Channel(format!(
                    "Feishu send message error: {val}"
                )));
            }
            let message_id = val
                .pointer("/data/message_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            Ok(MessageReceipt {
                channel_id: "feishu".to_string(),
                conversation_id: message.conversation_id,
                message_id,
                sent_at: now_unix_secs(),
            })
        })
    }

    fn edit_message(
        &self,
        receipt: &MessageReceipt,
        new_text: &str,
    ) -> BoxFuture<'_, Result<(), PartnerError>> {
        let message_id = receipt.message_id.clone();
        let content_json = build_feishu_markdown_card(new_text);
        Box::pin(async move {
            let token = self.get_tenant_token().await?;
            let url = format!("{}/open-apis/im/v1/messages/{message_id}", self.api_base);
            let val: Value = self
                .http
                .patch(&url)
                .bearer_auth(&token)
                .json(&json!({ "content": content_json }))
                .send()
                .await?
                .json()
                .await?;
            if val.get("code").and_then(Value::as_i64) != Some(0) {
                return Err(PartnerError::Channel(format!(
                    "Feishu patch card error: {val}"
                )));
            }
            Ok(())
        })
    }
}

pub struct FeishuAdapterFactory;

impl AdapterFactory for FeishuAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "feishu"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(FeishuAdapter::from_config(config)?))
    }
}
