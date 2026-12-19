//! Native Rust `WeixinAdapter` & `WeixinQrClient` (`Phase 2.4`):
//! Pure HTTP personal WeChat (`ilinkai.weixin.qq.com`) protocol matching Python
//! `weixin_qr.py` and `weixin.py` — zero local WeChat client or sidecar required.
//! - QR login exchange (`get_bot_qrcode` + `get_qrcode_status` + `scaned_but_redirect` host handoff)
//! - Authenticated `ilink/bot/getupdates` long-poll with cursor & `context_token` preservation
//! - `ilink/bot/sendmessage` reply delivery

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter};
use crate::protocol::{
    ChannelAccountConfig, ChannelCapabilities, InboundMessage, MessageContent, MessageReceipt,
    OutboundMessage, now_unix_secs, sanitize_metadata,
};

pub const ILINK_DEFAULT_BASE_URL: &str = "https://ilinkai.weixin.qq.com";
pub const ILINK_APP_ID: &str = "bot";
pub const BOT_TYPE_PERSONAL: &str = "3";
pub const WEIXIN_CHANNEL_VERSION: &str = "2.1.1";
pub const ILINK_APP_CLIENT_VERSION: u32 = (2 << 16) | (1 << 8) | 1; // 0x00020101 = 131329

pub const ITEM_TEXT: i64 = 1;
pub const ITEM_IMAGE: i64 = 2;
pub const ITEM_VOICE: i64 = 3;
pub const ITEM_FILE: i64 = 4;
pub const ITEM_VIDEO: i64 = 5;

pub const MESSAGE_TYPE_BOT: i64 = 2;
pub const MESSAGE_STATE_FINISH: i64 = 2;
pub const ERRCODE_SESSION_EXPIRED: i64 = -14;

/// Fresh QR login payload returned by `ilink/bot/get_bot_qrcode`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WeixinQrCode {
    pub qrcode_id: String,
    pub scan_payload: String,
}

/// Decoded status of one `ilink/bot/get_qrcode_status` poll.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum WeixinQrOutcome {
    Waiting,
    Scanned {
        #[serde(default)]
        poll_base_url: String,
    },
    Confirmed {
        token: String,
        base_url: String,
        bot_id: String,
        user_id: String,
    },
    Expired,
    Error,
    Unknown,
}

pub fn normalize_ilink_host(value: &str) -> String {
    let host = value.trim();
    if host.is_empty() {
        return String::new();
    }
    if host.starts_with("http://") || host.starts_with("https://") {
        host.trim_end_matches('/').to_string()
    } else {
        format!("https://{}", host.trim_end_matches('/'))
    }
}

/// Generate per-request `X-WECHAT-UIN`: random uint32 -> decimal string -> base64.
pub fn random_wechat_uin() -> String {
    let uin: u32 = rand::random();
    base64::engine::general_purpose::STANDARD.encode(uin.to_string().as_bytes())
}

fn build_ilink_headers(token: Option<&str>, route_tag: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let pairs: [(&str, String); 5] = [
        ("x-wechat-uin", random_wechat_uin()),
        ("content-type", "application/json".to_string()),
        ("authorizationtype", "ilink_bot_token".to_string()),
        ("ilink-app-id", ILINK_APP_ID.to_string()),
        (
            "ilink-app-clientversion",
            ILINK_APP_CLIENT_VERSION.to_string(),
        ),
    ];
    for (k, v) in pairs {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            headers.insert(name, val);
        }
    }
    if let Some(tok) = token.filter(|s| !s.trim().is_empty())
        && let Ok(val) = HeaderValue::from_str(&format!("Bearer {}", tok.trim()))
    {
        headers.insert(HeaderName::from_static("authorization"), val);
    }
    if !route_tag.trim().is_empty()
        && let Ok(val) = HeaderValue::from_str(route_tag.trim())
    {
        headers.insert(HeaderName::from_static("skroutetag"), val);
    }
    headers
}

/// Pure, testable interpreter for `ilink/bot/get_qrcode_status` responses.
pub fn interpret_qr_status(payload: &Value) -> WeixinQrOutcome {
    let Some(obj) = payload.as_object() else {
        return WeixinQrOutcome::Unknown;
    };
    match obj.get("status").and_then(Value::as_str).unwrap_or("") {
        "confirmed" => {
            let token = obj
                .get("bot_token")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim()
                .to_string();
            if token.is_empty() {
                return WeixinQrOutcome::Error;
            }
            let base_url = obj
                .get("baseurl")
                .and_then(Value::as_str)
                .map(normalize_ilink_host)
                .unwrap_or_default();
            WeixinQrOutcome::Confirmed {
                token,
                base_url,
                bot_id: obj
                    .get("ilink_bot_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                user_id: obj
                    .get("ilink_user_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
            }
        }
        "scaned_but_redirect" | "scanned" => {
            let redirect = obj
                .get("redirect_host")
                .and_then(Value::as_str)
                .map(normalize_ilink_host)
                .unwrap_or_default();
            WeixinQrOutcome::Scanned {
                poll_base_url: redirect,
            }
        }
        "expired" => WeixinQrOutcome::Expired,
        "wait" => WeixinQrOutcome::Waiting,
        _ => WeixinQrOutcome::Unknown,
    }
}

/// Stateless HTTP client driving personal-WeChat QR login for WebUI onboarding routes.
#[derive(Debug, Clone)]
pub struct WeixinQrClient {
    http: reqwest::Client,
}

impl WeixinQrClient {
    pub fn new() -> Result<Self, PartnerError> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(20))
            .build()?;
        Ok(Self { http })
    }

    pub async fn fetch_qr_code(
        &self,
        base_url: &str,
        route_tag: &str,
    ) -> Result<WeixinQrCode, PartnerError> {
        let base = if base_url.trim().is_empty() {
            ILINK_DEFAULT_BASE_URL
        } else {
            base_url.trim_end_matches('/')
        };
        let url = format!("{base}/ilink/bot/get_bot_qrcode?bot_type={BOT_TYPE_PERSONAL}");
        let resp = self
            .http
            .get(&url)
            .headers(build_ilink_headers(None, route_tag))
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "Weixin get_bot_qrcode HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        let qrcode_id = val
            .get("qrcode")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if qrcode_id.is_empty() {
            return Err(PartnerError::Channel(format!(
                "Weixin did not return a QR code: {val}"
            )));
        }
        let content = val
            .get("qrcode_img_content")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        Ok(WeixinQrCode {
            scan_payload: if content.is_empty() {
                qrcode_id.clone()
            } else {
                content
            },
            qrcode_id,
        })
    }

    pub async fn poll_qr_code(
        &self,
        base_url: &str,
        qrcode_id: &str,
        route_tag: &str,
    ) -> Result<WeixinQrOutcome, PartnerError> {
        let base = if base_url.trim().is_empty() {
            ILINK_DEFAULT_BASE_URL
        } else {
            base_url.trim_end_matches('/')
        };
        let url = format!("{base}/ilink/bot/get_qrcode_status?qrcode={qrcode_id}");
        let resp = self
            .http
            .get(&url)
            .headers(build_ilink_headers(None, route_tag))
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "Weixin get_qrcode_status HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        Ok(interpret_qr_status(&val))
    }
}

// ── WeixinAdapter (HTTP Long-Poll + Reply) ───────────────────────────────

pub struct WeixinAdapter {
    account_id: String,
    token: String,
    base_url: String,
    route_tag: String,
    poll_interval_ms: u64,
    http: reqwest::Client,
    /// Long-poll cursor preserved across reconnects.
    get_updates_buf: Arc<Mutex<String>>,
    /// Required per-user `context_token` for `ilink/bot/sendmessage`.
    context_tokens: Arc<Mutex<HashMap<String, String>>>,
}

impl WeixinAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let token = {
            let t = config.str_field("bot_token");
            if t.is_empty() {
                config.str_field("token")
            } else {
                t
            }
        };
        let base_url = {
            let raw = config.str_field("base_url");
            if raw.is_empty() {
                ILINK_DEFAULT_BASE_URL.to_string()
            } else {
                raw.trim_end_matches('/').to_string()
            }
        };
        let poll_timeout_secs = config
            .raw
            .get("poll_timeout")
            .and_then(Value::as_u64)
            .unwrap_or(35);
        let poll_interval_ms = config
            .raw
            .get("poll_interval_ms")
            .and_then(Value::as_u64)
            .unwrap_or(100);
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(poll_timeout_secs + 10))
            .build()?;
        Ok(Self {
            account_id: config.account_id.clone(),
            token,
            base_url,
            route_tag: config.str_field("route_tag"),
            poll_interval_ms,
            http,
            get_updates_buf: Arc::new(Mutex::new(String::new())),
            context_tokens: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn parse_weixin_message(&self, msg: &Value, partner_id: &str) -> Option<InboundMessage> {
        if msg.get("message_type").and_then(Value::as_i64) == Some(MESSAGE_TYPE_BOT) {
            return None;
        }
        let from_user_id = msg
            .get("from_user_id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if from_user_id.is_empty() {
            return None;
        }
        if let Some(ctx_tok) = msg
            .get("context_token")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            self.context_tokens
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(from_user_id.clone(), ctx_tok.to_string());
        }

        let mut parts = Vec::new();
        if let Some(items) = msg.get("item_list").and_then(Value::as_array) {
            for item in items {
                let itype = item.get("type").and_then(Value::as_i64).unwrap_or(0);
                match itype {
                    ITEM_TEXT => {
                        let text = item
                            .pointer("/text_item/text")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .trim();
                        if text.is_empty() {
                            continue;
                        }
                        if let Some(ref_msg) = item.get("ref_msg") {
                            let mut ref_parts = Vec::new();
                            if let Some(title) = ref_msg.get("title").and_then(Value::as_str)
                                && !title.trim().is_empty()
                            {
                                ref_parts.push(title.trim().to_string());
                            }
                            if let Some(ref_txt) = ref_msg
                                .pointer("/message_item/text_item/text")
                                .and_then(Value::as_str)
                                && !ref_txt.trim().is_empty()
                            {
                                ref_parts.push(ref_txt.trim().to_string());
                            }
                            if ref_parts.is_empty() {
                                parts.push(text.to_string());
                            } else {
                                parts.push(format!("[引用: {}]\n{text}", ref_parts.join(" | ")));
                            }
                        } else {
                            parts.push(text.to_string());
                        }
                    }
                    ITEM_VOICE => {
                        let vt = item
                            .pointer("/voice_item/text")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .trim();
                        if vt.is_empty() {
                            parts.push("[voice]".to_string());
                        } else {
                            parts.push(format!("[voice] {vt}"));
                        }
                    }
                    ITEM_IMAGE => parts.push("[image]".to_string()),
                    ITEM_FILE => {
                        let name = item
                            .pointer("/file_item/file_name")
                            .and_then(Value::as_str)
                            .unwrap_or("file");
                        parts.push(format!("[file: {name}]"));
                    }
                    ITEM_VIDEO => parts.push("[video]".to_string()),
                    _ => {}
                }
            }
        }
        let content = parts.join("\n");
        if content.trim().is_empty() {
            return None;
        }

        let msg_id = msg
            .get("message_id")
            .or_else(|| msg.get("seq"))
            .map(|v| match v {
                Value::String(s) => s.clone(),
                other => other.to_string(),
            })
            .filter(|s| !s.is_empty() && s != "null")
            .unwrap_or_else(|| {
                let ts = msg
                    .get("create_time_ms")
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                format!("{from_user_id}_{ts}")
            });

        Some(InboundMessage {
            channel_id: "weixin".to_string(),
            account_id: self.account_id.clone(),
            partner_id: partner_id.to_string(),
            sender_id: from_user_id.clone(),
            conversation_id: from_user_id,
            thread_id: None,
            message_id: msg_id,
            content: MessageContent::text(content),
            timestamp: now_unix_secs(),
            is_group: false,
            metadata: sanitize_metadata(json!({ "protocol": "ilink" })),
        })
    }
}

impl ChannelAdapter for WeixinAdapter {
    fn channel_type(&self) -> &'static str {
        "weixin"
    }

    fn account_id(&self) -> &str {
        &self.account_id
    }

    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            text: true,
            image: true,
            file: true,
            audio: true,
            video: true,
            rich_text: false,
            edit_message: false,
            reply_message: false,
            streaming: false,
            group_chat: false,
            max_text_len: 4000,
            stream_edit_interval_ms: 1_000,
        }
    }

    fn is_long_lived(&self) -> bool {
        !self.token.is_empty()
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            if self.token.is_empty() {
                ctx.set_setup_state(
                    "action_required",
                    "Scan the WeChat QR code in Partner Settings to obtain an iLink bot token.",
                    None,
                );
                return Ok(());
            }

            let url = format!("{}/ilink/bot/getupdates", self.base_url);
            loop {
                if ctx.cancel.is_cancelled() {
                    return Ok(());
                }
                let cursor = self
                    .get_updates_buf
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone();
                let body = json!({
                    "get_updates_buf": cursor,
                    "base_info": { "channel_version": WEIXIN_CHANNEL_VERSION },
                });

                let resp_res = tokio::select! {
                    () = ctx.cancel.cancelled() => return Ok(()),
                    res = self
                        .http
                        .post(&url)
                        .headers(build_ilink_headers(Some(&self.token), &self.route_tag))
                        .json(&body)
                        .send() => res,
                };

                let resp = match resp_res {
                    Ok(r) => r,
                    Err(e) if e.is_timeout() => continue,
                    Err(e) => return Err(PartnerError::Http(e)),
                };
                if !resp.status().is_success() {
                    return Err(PartnerError::Channel(format!(
                        "Weixin getupdates HTTP {}",
                        resp.status()
                    )));
                }
                let val: Value = resp.json().await?;
                let ret = val.get("ret").and_then(Value::as_i64).unwrap_or(0);
                let errcode = val.get("errcode").and_then(Value::as_i64).unwrap_or(0);
                if ret == ERRCODE_SESSION_EXPIRED || errcode == ERRCODE_SESSION_EXPIRED {
                    ctx.set_setup_state(
                        "action_required",
                        "WeChat session expired (errcode -14). Scan a new QR code to reconnect.",
                        None,
                    );
                    return Err(PartnerError::Channel(
                        "Weixin iLink session expired (-14)".into(),
                    ));
                }
                if ret != 0 || errcode != 0 {
                    return Err(PartnerError::Channel(format!(
                        "Weixin getupdates error: {val}"
                    )));
                }

                ctx.mark_connected();
                if let Some(new_buf) = val
                    .get("get_updates_buf")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    *self
                        .get_updates_buf
                        .lock()
                        .unwrap_or_else(|e| e.into_inner()) = new_buf.to_string();
                }

                if let Some(msgs) = val.get("msgs").and_then(Value::as_array) {
                    for raw_msg in msgs {
                        if let Some(inbound) = self.parse_weixin_message(raw_msg, &ctx.partner_id)
                            && ctx.inbound_tx.send(inbound).await.is_err()
                        {
                            return Ok(());
                        }
                    }
                }

                tokio::select! {
                    () = ctx.cancel.cancelled() => return Ok(()),
                    () = tokio::time::sleep(Duration::from_millis(self.poll_interval_ms)) => {}
                }
            }
        })
    }

    fn send(
        &self,
        message: OutboundMessage,
    ) -> BoxFuture<'_, Result<MessageReceipt, PartnerError>> {
        Box::pin(async move {
            if self.token.is_empty() {
                return Err(PartnerError::Channel(
                    "Weixin bot_token not configured".into(),
                ));
            }
            let client_id = format!("deeptutor-{}", &Uuid::new_v4().simple().to_string()[..12]);
            let ctx_token = self
                .context_tokens
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(&message.conversation_id)
                .cloned();
            let mut weixin_msg = json!({
                "from_user_id": "",
                "to_user_id": message.conversation_id,
                "client_id": client_id,
                "message_type": MESSAGE_TYPE_BOT,
                "message_state": MESSAGE_STATE_FINISH,
                "item_list": [
                    {
                        "type": ITEM_TEXT,
                        "text_item": { "text": message.content.as_text() }
                    }
                ]
            });
            if let Some(ct) = ctx_token {
                weixin_msg["context_token"] = json!(ct);
            }
            let body = json!({
                "msg": weixin_msg,
                "base_info": { "channel_version": WEIXIN_CHANNEL_VERSION },
            });
            let url = format!("{}/ilink/bot/sendmessage", self.base_url);
            let resp = self
                .http
                .post(&url)
                .headers(build_ilink_headers(Some(&self.token), &self.route_tag))
                .json(&body)
                .send()
                .await?;
            if !resp.status().is_success() {
                return Err(PartnerError::Channel(format!(
                    "Weixin sendmessage HTTP {}",
                    resp.status()
                )));
            }
            let val: Value = resp.json().await.unwrap_or(json!({}));
            let ret = val.get("ret").and_then(Value::as_i64).unwrap_or(0);
            let errcode = val.get("errcode").and_then(Value::as_i64).unwrap_or(0);
            if ret != 0 || errcode != 0 {
                return Err(PartnerError::Channel(format!(
                    "Weixin sendmessage error: {val}"
                )));
            }
            Ok(MessageReceipt {
                channel_id: "weixin".to_string(),
                conversation_id: message.conversation_id,
                message_id: client_id,
                sent_at: now_unix_secs(),
            })
        })
    }
}

pub struct WeixinAdapterFactory;

impl AdapterFactory for WeixinAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "weixin"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(WeixinAdapter::from_config(config)?))
    }
}
