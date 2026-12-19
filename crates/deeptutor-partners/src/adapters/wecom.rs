//! Native Rust `WeComAdapter` (`Phase 2.3`):
//! - Mode A (Modern): WeCom AI Bot WebSocket long connection (`wss://openws.work.weixin.qq.com`)
//!   with `aibot_subscribe`, heartbeat `ping`, `aibot_msg_callback`, `enter_chat` welcome reply,
//!   and `aibot_respond_msg` streaming replies (zero public IP required)
//! - Mode B (Enterprise Corp App): Pure-Rust AES-256-CBC (32-byte PKCS#7) XML callback
//!   encryption/decryption + SHA-1 signature verification + REST `/cgi-bin/message/send`

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use aes::Aes256;
use base64::Engine as _;
use cbc::cipher::block_padding::NoPadding;
use cbc::cipher::{BlockDecryptMut, BlockEncryptMut, KeyIvInit};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use uuid::Uuid;

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter, WebhookOutcome};
use crate::domestic::DomesticImClient;
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

type Aes256CbcDec = cbc::Decryptor<Aes256>;
type Aes256CbcEnc = cbc::Encryptor<Aes256>;

pub const WECOM_AIBOT_WS_URL: &str = "wss://openws.work.weixin.qq.com";

// ── WeCom AES-256-CBC (32-byte PKCS#7) Crypto ────────────────────────────

fn decode_wecom_aes_key(encoding_aes_key: &str) -> Result<[u8; 32], PartnerError> {
    let trimmed = encoding_aes_key.trim();
    let padded = if trimmed.ends_with('=') {
        trimmed.to_string()
    } else {
        format!("{trimmed}=")
    };
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(&padded)
        .map_err(|e| PartnerError::Channel(format!("WeCom encoding_aes_key base64 error: {e}")))?;
    if bytes.len() != 32 {
        return Err(PartnerError::Channel(format!(
            "WeCom encoding_aes_key must decode to 32 bytes, got {}",
            bytes.len()
        )));
    }
    let mut key = [0u8; 32];
    key.copy_from_slice(&bytes);
    Ok(key)
}

/// Encrypt a WeCom callback payload using official AES-256-CBC + 32-byte PKCS#7 framing:
/// `base64(AES_256_CBC(rand16 || be32(len) || plaintext || corp_id || pkcs7_32))`.
pub fn wecom_encrypt(
    encoding_aes_key: &str,
    corp_id: &str,
    plaintext: &str,
) -> Result<String, PartnerError> {
    let key = decode_wecom_aes_key(encoding_aes_key)?;
    let iv = &key[..16];
    let rand16: [u8; 16] = rand::random();
    let msg_bytes = plaintext.as_bytes();
    let corp_bytes = corp_id.as_bytes();
    let msg_len = (msg_bytes.len() as u32).to_be_bytes();

    let raw_len = 16 + 4 + msg_bytes.len() + corp_bytes.len();
    let pad_len = 32 - (raw_len % 32);
    let mut buf = Vec::with_capacity(raw_len + pad_len);
    buf.extend_from_slice(&rand16);
    buf.extend_from_slice(&msg_len);
    buf.extend_from_slice(msg_bytes);
    buf.extend_from_slice(corp_bytes);
    buf.resize(raw_len + pad_len, pad_len as u8);

    let total = buf.len();
    let encrypted = Aes256CbcEnc::new_from_slices(&key, iv)
        .map_err(|e| PartnerError::Channel(format!("WeCom AES init error: {e}")))?
        .encrypt_padded_mut::<NoPadding>(&mut buf, total)
        .map_err(|_| PartnerError::Channel("WeCom AES-CBC encryption failed".into()))?;
    Ok(base64::engine::general_purpose::STANDARD.encode(encrypted))
}

/// Decrypt a WeCom callback `<Encrypt>` / `echostr` base64 payload and validate `corp_id`.
pub fn wecom_decrypt(
    encoding_aes_key: &str,
    expected_corp_id: &str,
    encrypted_b64: &str,
) -> Result<String, PartnerError> {
    let key = decode_wecom_aes_key(encoding_aes_key)?;
    let iv = &key[..16];
    let mut buf = base64::engine::general_purpose::STANDARD
        .decode(encrypted_b64.trim())
        .map_err(|e| PartnerError::Channel(format!("WeCom encrypted base64 error: {e}")))?;
    if buf.is_empty() || !buf.len().is_multiple_of(16) {
        return Err(PartnerError::Channel(
            "WeCom ciphertext length must be a non-zero multiple of 16".into(),
        ));
    }

    let decrypted = Aes256CbcDec::new_from_slices(&key, iv)
        .map_err(|e| PartnerError::Channel(format!("WeCom AES init error: {e}")))?
        .decrypt_padded_mut::<NoPadding>(&mut buf)
        .map_err(|_| PartnerError::Channel("WeCom AES-CBC decryption failed".into()))?;

    let pad = *decrypted
        .last()
        .ok_or_else(|| PartnerError::Channel("WeCom decrypted payload empty".into()))?
        as usize;
    if pad == 0 || pad > 32 || pad > decrypted.len() {
        return Err(PartnerError::Channel("WeCom invalid PKCS#7 padding".into()));
    }
    if !decrypted[decrypted.len() - pad..]
        .iter()
        .all(|&b| b as usize == pad)
    {
        return Err(PartnerError::Channel(
            "WeCom corrupted PKCS#7 padding bytes".into(),
        ));
    }

    let unpadded = &decrypted[..decrypted.len() - pad];
    if unpadded.len() < 20 {
        return Err(PartnerError::Channel(
            "WeCom decrypted frame shorter than 20-byte header".into(),
        ));
    }
    let msg_len =
        u32::from_be_bytes([unpadded[16], unpadded[17], unpadded[18], unpadded[19]]) as usize;
    if 20 + msg_len > unpadded.len() {
        return Err(PartnerError::Channel(
            "WeCom decrypted msg_len exceeds frame bounds".into(),
        ));
    }
    let msg_bytes = &unpadded[20..20 + msg_len];
    let receive_id = String::from_utf8_lossy(&unpadded[20 + msg_len..]);
    if !expected_corp_id.is_empty() && receive_id != expected_corp_id {
        return Err(PartnerError::Channel(format!(
            "WeCom corp_id mismatch: expected `{expected_corp_id}`, got `{receive_id}`"
        )));
    }
    String::from_utf8(msg_bytes.to_vec())
        .map_err(|e| PartnerError::Channel(format!("WeCom decrypted payload invalid UTF-8: {e}")))
}

fn extract_xml_tag(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    let inner = xml[start..end].trim();
    if let Some(rest) = inner.strip_prefix("<![CDATA[")
        && let Some(val) = rest.strip_suffix("]]>")
    {
        return Some(val.to_string());
    }
    Some(inner.to_string())
}

// ── WeComAdapter Implementation ──────────────────────────────────────────

pub struct WeComAdapter {
    partner_id: String,
    account_id: String,
    // AI Bot WebSocket credentials
    bot_id: String,
    ws_url: String,
    welcome_message: String,
    heartbeat_secs: u64,
    // Enterprise Corp App credentials
    corp_id: String,
    agent_id: i64,
    secret: String,
    token: String,
    encoding_aes_key: String,
    api_base: String,
    // Shared state
    token_cache: Arc<AsyncMutex<Option<(String, Instant)>>>,
    ws_outbound: Arc<Mutex<Option<mpsc::UnboundedSender<String>>>>,
    /// Latest `req_id` per `chat_id` for `aibot_respond_msg` WS replies.
    chat_req_ids: Arc<Mutex<HashMap<String, String>>>,
}

impl WeComAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let ws_url = {
            let custom = config.str_field("ws_url");
            if custom.is_empty() {
                WECOM_AIBOT_WS_URL.to_string()
            } else {
                custom
            }
        };
        let api_base = {
            let custom = config.str_field("api_base");
            if custom.is_empty() {
                "https://qyapi.weixin.qq.com".to_string()
            } else {
                custom.trim_end_matches('/').to_string()
            }
        };
        let agent_id = config
            .raw
            .get("agent_id")
            .and_then(|v| {
                v.as_i64()
                    .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i64>().ok()))
            })
            .unwrap_or(0);
        let heartbeat_secs = config
            .raw
            .get("heartbeat_secs")
            .and_then(Value::as_u64)
            .unwrap_or(30)
            .max(1);
        Ok(Self {
            partner_id: config.partner_id.clone(),
            account_id: config.account_id.clone(),
            bot_id: config.str_field("bot_id"),
            ws_url,
            welcome_message: config.str_field("welcome_message"),
            heartbeat_secs,
            corp_id: config.str_field("corp_id"),
            agent_id,
            secret: config.str_field("secret"),
            token: config.str_field("token"),
            encoding_aes_key: config.str_field("encoding_aes_key"),
            api_base,
            token_cache: Arc::new(AsyncMutex::new(None)),
            ws_outbound: Arc::new(Mutex::new(None)),
            chat_req_ids: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn gen_req_id(prefix: &str) -> String {
        format!("{prefix}_{}", &Uuid::new_v4().simple().to_string()[..12])
    }

    fn parse_aibot_body(&self, body: &Value, partner_id: &str) -> Option<InboundMessage> {
        let msg_type = body
            .get("msgtype")
            .and_then(Value::as_str)
            .unwrap_or("text");
        let sender_id = body
            .pointer("/from/userid")
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        let chat_type = body
            .get("chattype")
            .and_then(Value::as_str)
            .unwrap_or("single");
        let chat_id = body
            .get("chatid")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .unwrap_or(&sender_id)
            .to_string();
        let message_id = body
            .get("msgid")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| {
                let ts = body.get("sendertime").and_then(Value::as_i64).unwrap_or(0);
                format!("{chat_id}_{ts}")
            });

        let text = match msg_type {
            "text" => body
                .pointer("/text/content")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string(),
            "voice" => {
                let vc = body
                    .pointer("/voice/content")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if vc.is_empty() {
                    "[voice]".to_string()
                } else {
                    format!("[voice] {vc}")
                }
            }
            "mixed" => {
                let mut parts = Vec::new();
                if let Some(items) = body.pointer("/mixed/item").and_then(Value::as_array) {
                    for item in items {
                        let t = item.get("type").and_then(Value::as_str).unwrap_or("");
                        if t == "text" {
                            if let Some(c) = item.pointer("/text/content").and_then(Value::as_str) {
                                parts.push(c.trim().to_string());
                            }
                        } else if !t.is_empty() {
                            parts.push(format!("[{t}]"));
                        }
                    }
                }
                parts.join("\n")
            }
            "image" => "[image]".to_string(),
            "file" => {
                let name = body
                    .pointer("/file/name")
                    .and_then(Value::as_str)
                    .unwrap_or("file");
                format!("[file: {name}]")
            }
            other => format!("[{other}]"),
        };

        if text.is_empty() {
            return None;
        }

        Some(InboundMessage {
            channel_id: "wecom".to_string(),
            account_id: self.account_id.clone(),
            partner_id: partner_id.to_string(),
            sender_id,
            conversation_id: chat_id,
            thread_id: None,
            message_id,
            content: MessageContent::text(text),
            timestamp: now_unix_secs(),
            is_group: chat_type == "group",
            metadata: sanitize_metadata(json!({
                "msg_type": msg_type,
                "chat_type": chat_type,
            })),
        })
    }

    async fn get_corp_access_token(&self) -> Result<String, PartnerError> {
        {
            let guard = self.token_cache.lock().await;
            if let Some((tok, exp)) = guard.as_ref()
                && Instant::now() < *exp
            {
                return Ok(tok.clone());
            }
        }
        let client = DomesticImClient::new()?;
        let token = client
            .wecom_get_token(&self.api_base, &self.corp_id, &self.secret)
            .await?;
        *self.token_cache.lock().await =
            Some((token.clone(), Instant::now() + Duration::from_secs(7000)));
        Ok(token)
    }

    /// Push a streaming reply frame (`aibot_respond_msg`) over the active AI Bot WebSocket.
    pub fn send_ws_stream_frame(
        &self,
        conversation_id: &str,
        stream_id: &str,
        content: &str,
        finish: bool,
    ) -> Result<(), PartnerError> {
        let req_id = self
            .chat_req_ids
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(conversation_id)
            .cloned()
            .ok_or_else(|| {
                PartnerError::Channel(format!(
                    "WeCom AI Bot has no cached req_id for chat `{conversation_id}`"
                ))
            })?;
        let tx = self
            .ws_outbound
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(|| PartnerError::Channel("WeCom AI Bot WebSocket not connected".into()))?;
        let frame = json!({
            "cmd": "aibot_respond_msg",
            "headers": { "req_id": req_id },
            "body": {
                "msgtype": "stream",
                "stream": {
                    "id": stream_id,
                    "finish": finish,
                    "content": content,
                }
            }
        });
        tx.send(frame.to_string())
            .map_err(|_| PartnerError::Channel("WeCom AI Bot outbound WS channel closed".into()))
    }
}

impl ChannelAdapter for WeComAdapter {
    fn channel_type(&self) -> &'static str {
        "wecom"
    }

    fn account_id(&self) -> &str {
        &self.account_id
    }

    fn capabilities(&self) -> ChannelCapabilities {
        let has_ws = !self.bot_id.is_empty() && !self.secret.is_empty();
        ChannelCapabilities {
            text: true,
            image: true,
            file: true,
            audio: true,
            video: false,
            rich_text: true,
            edit_message: has_ws,
            reply_message: false,
            streaming: has_ws,
            group_chat: true,
            max_text_len: 4096,
            stream_edit_interval_ms: 400,
        }
    }

    fn is_long_lived(&self) -> bool {
        !self.bot_id.is_empty() && !self.secret.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if !self.is_long_lived() {
                return Ok(());
            }
            let (ws_stream, _) = tokio_tungstenite::connect_async(&self.ws_url)
                .await
                .map_err(|e| {
                    PartnerError::Channel(format!("WeCom AI Bot WS connect error: {e}"))
                })?;

            let (mut write, mut read) = ws_stream.split();
            let sub_req_id = Self::gen_req_id("aibot_subscribe");
            let subscribe = json!({
                "cmd": "aibot_subscribe",
                "headers": { "req_id": sub_req_id },
                "body": {
                    "bot_id": self.bot_id,
                    "secret": self.secret,
                }
            });
            write
                .send(WsMessage::Text(subscribe.to_string().into()))
                .await
                .map_err(|e| PartnerError::Channel(format!("WeCom subscribe send error: {e}")))?;

            let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
            *self.ws_outbound.lock().unwrap_or_else(|e| e.into_inner()) = Some(out_tx);

            let mut ping_ticker = tokio::time::interval(Duration::from_secs(self.heartbeat_secs));
            ping_ticker.tick().await;

            let result = loop {
                tokio::select! {
                    () = ctx.cancel.cancelled() => {
                        let _ = write.send(WsMessage::Close(None)).await;
                        break Ok(());
                    }
                    _ = ping_ticker.tick() => {
                        let ping = json!({
                            "cmd": "ping",
                            "headers": { "req_id": Self::gen_req_id("ping") }
                        });
                        if let Err(e) = write.send(WsMessage::Text(ping.to_string().into())).await {
                            break Err(PartnerError::Channel(format!("WeCom ping failed: {e}")));
                        }
                    }
                    maybe_out = out_rx.recv() => {
                        if let Some(payload) = maybe_out
                            && let Err(e) = write.send(WsMessage::Text(payload.into())).await
                        {
                            break Err(PartnerError::Channel(format!("WeCom WS write failed: {e}")));
                        }
                    }
                    maybe_msg = read.next() => {
                        let Some(ws_res) = maybe_msg else {
                            break Err(PartnerError::Channel("WeCom WS closed".into()));
                        };
                        let ws_msg = match ws_res {
                            Ok(m) => m,
                            Err(e) => break Err(PartnerError::Channel(format!("WeCom WS read error: {e}"))),
                        };
                        match ws_msg {
                            WsMessage::Text(txt) => {
                                let frame: Value = match serde_json::from_str(&txt) {
                                    Ok(v) => v,
                                    Err(_) => continue,
                                };
                                ctx.touch_event();
                                let cmd = frame.get("cmd").and_then(Value::as_str).unwrap_or("");
                                let req_id = frame
                                    .pointer("/headers/req_id")
                                    .and_then(Value::as_str)
                                    .unwrap_or("")
                                    .to_string();

                                if req_id == sub_req_id {
                                    let errcode = frame.get("errcode").and_then(Value::as_i64).unwrap_or(0);
                                    if errcode == 0 {
                                        ctx.mark_connected();
                                    } else {
                                        break Err(PartnerError::Channel(format!(
                                            "WeCom subscribe rejected: {frame}"
                                        )));
                                    }
                                    continue;
                                }

                                match cmd {
                                    "aibot_msg_callback" => {
                                        if let Some(body) = frame.get("body")
                                            && let Some(inbound) = self.parse_aibot_body(body, &ctx.partner_id)
                                        {
                                            if !req_id.is_empty() {
                                                let mut map = self
                                                    .chat_req_ids
                                                    .lock()
                                                    .unwrap_or_else(|e| e.into_inner());
                                                if map.len() > 1024 {
                                                    map.clear();
                                                }
                                                map.insert(inbound.conversation_id.clone(), req_id);
                                            }
                                            if ctx.inbound_tx.send(inbound).await.is_err() {
                                                break Ok(());
                                            }
                                        }
                                    }
                                    "aibot_event_callback" => {
                                        let ev_type = frame
                                            .pointer("/body/event/eventtype")
                                            .or_else(|| frame.pointer("/body/eventtype"))
                                            .and_then(Value::as_str)
                                            .unwrap_or("");
                                        if ev_type == "enter_chat"
                                            && !self.welcome_message.is_empty()
                                            && !req_id.is_empty()
                                        {
                                            let welcome = json!({
                                                "cmd": "aibot_respond_welcome_msg",
                                                "headers": { "req_id": req_id },
                                                "body": {
                                                    "msgtype": "text",
                                                    "text": { "content": self.welcome_message }
                                                }
                                            });
                                            let _ = write.send(WsMessage::Text(welcome.to_string().into())).await;
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            WsMessage::Ping(p) => {
                                let _ = write.send(WsMessage::Pong(p)).await;
                            }
                            WsMessage::Close(_) => {
                                break Err(PartnerError::Channel("WeCom WS closed by server".into()));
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

    fn handle_webhook(
        &self,
        _headers: &HashMap<String, String>,
        query: &HashMap<String, String>,
        body: &[u8],
    ) -> BoxFuture<'_, Result<WebhookOutcome, PartnerError>> {
        let query = query.clone();
        let body = body.to_vec();
        Box::pin(async move {
            let sig = query.get("msg_signature").map(String::as_str).unwrap_or("");
            let ts = query.get("timestamp").map(String::as_str).unwrap_or("");
            let nonce = query.get("nonce").map(String::as_str).unwrap_or("");

            // 1. URL verification GET callback with `echostr`.
            if let Some(echostr) = query.get("echostr").filter(|s| !s.is_empty()) {
                if !self.token.is_empty()
                    && !DomesticImClient::wecom_verify_signature(
                        &self.token,
                        ts,
                        nonce,
                        echostr,
                        sig,
                    )
                {
                    return Err(PartnerError::Channel(
                        "Invalid WeCom echostr SHA-1 signature".into(),
                    ));
                }
                let plain = if !self.encoding_aes_key.is_empty() {
                    wecom_decrypt(&self.encoding_aes_key, &self.corp_id, echostr)?
                } else {
                    echostr.clone()
                };
                return Ok(WebhookOutcome::Challenge(json!({ "echostr": plain })));
            }

            // 2. Encrypted or plain XML callback POST.
            let raw_xml = String::from_utf8_lossy(&body);
            let inner_xml = if let Some(enc) = extract_xml_tag(&raw_xml, "Encrypt") {
                if !self.token.is_empty()
                    && !DomesticImClient::wecom_verify_signature(&self.token, ts, nonce, &enc, sig)
                {
                    return Err(PartnerError::Channel(
                        "Invalid WeCom XML SHA-1 signature".into(),
                    ));
                }
                if self.encoding_aes_key.is_empty() {
                    return Err(PartnerError::Channel(
                        "WeCom encrypted XML received without encoding_aes_key".into(),
                    ));
                }
                wecom_decrypt(&self.encoding_aes_key, &self.corp_id, &enc)?
            } else {
                raw_xml.into_owned()
            };

            let content = extract_xml_tag(&inner_xml, "Content")
                .unwrap_or_default()
                .trim()
                .to_string();
            if content.is_empty() {
                return Ok(WebhookOutcome::Ignored);
            }
            let sender = extract_xml_tag(&inner_xml, "FromUserName")
                .unwrap_or_else(|| "unknown".to_string());
            let msg_id = extract_xml_tag(&inner_xml, "MsgId").unwrap_or_default();
            let msg_type = extract_xml_tag(&inner_xml, "MsgType").unwrap_or_else(|| "text".into());

            Ok(WebhookOutcome::Message(Box::new(InboundMessage {
                channel_id: "wecom".to_string(),
                account_id: self.account_id.clone(),
                partner_id: self.partner_id.clone(),
                sender_id: sender.clone(),
                conversation_id: sender,
                thread_id: None,
                message_id: msg_id,
                content: MessageContent::text(content),
                timestamp: now_unix_secs(),
                is_group: false,
                metadata: sanitize_metadata(json!({ "msg_type": msg_type })),
            })))
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            let text = message.content.as_text();

            // Mode A: Active AI Bot WebSocket reply.
            if self
                .ws_outbound
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .is_some()
            {
                let stream_id = Self::gen_req_id("stream");
                let is_streaming_start = message
                    .metadata
                    .get("streaming")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                self.send_ws_stream_frame(
                    &message.conversation_id,
                    &stream_id,
                    &text,
                    !is_streaming_start,
                )?;
                return Ok(MessageReceipt {
                    channel_id: "wecom".to_string(),
                    conversation_id: message.conversation_id,
                    message_id: stream_id,
                    sent_at: now_unix_secs(),
                });
            }

            // Mode B: Enterprise Corp App REST API fallback.
            if !self.corp_id.is_empty() && !self.secret.is_empty() {
                let token = self.get_corp_access_token().await?;
                let client = DomesticImClient::new()?;
                let receipt = client
                    .wecom_send_text(
                        &self.api_base,
                        &token,
                        self.agent_id,
                        &message.conversation_id,
                        &text,
                    )
                    .await?;
                return Ok(MessageReceipt {
                    channel_id: "wecom".to_string(),
                    conversation_id: message.conversation_id,
                    message_id: receipt.external_message_id,
                    sent_at: now_unix_secs(),
                });
            }

            Err(PartnerError::Channel(
                "WeCom adapter has neither active AI Bot WS nor corp_id/secret configured".into(),
            ))
        })
    }

    fn edit_message(
        &self,
        receipt: &MessageReceipt,
        new_text: &str,
    ) -> BoxFuture<'_, Result<(), PartnerError>> {
        let conv = receipt.conversation_id.clone();
        let stream_id = receipt.message_id.clone();
        let text = new_text.to_string();
        Box::pin(async move { self.send_ws_stream_frame(&conv, &stream_id, &text, true) })
    }
}

pub struct WeComAdapterFactory;

impl AdapterFactory for WeComAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "wecom"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(WeComAdapter::from_config(config)?))
    }
}
