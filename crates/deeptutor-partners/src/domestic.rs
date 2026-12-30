//! Native Rust `M-09` Domestic IM Channel Adapters:
//! Feishu/Lark, DingTalk, WeCom (企业微信), QQ Bot, and Weixin QR Login State Machine.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha1::Sha1;
use sha2::{Digest, Sha256};

use crate::PartnerError;
use crate::channels::{InboundMessage, OutboundReceipt};

type HmacSha256 = Hmac<Sha256>;

/// JSON-Schema definitions for all 5 domestic IM channels (`feishu`, `dingtalk`, `wecom`, `qq`, `weixin`).
pub fn domestic_channel_schemas() -> Map<String, Value> {
    let specs: &[(&str, &str, Value, &[&str], Value)] = &[
        (
            "feishu",
            "Feishu / Lark (飞书)",
            json!({"enabled": false, "app_id": "", "app_secret": "", "domain": "feishu", "encrypt_key": "", "verification_token": "", "reply_in_thread": true, "streaming": true, "allow_from": []}),
            &["app_secret", "encrypt_key", "verification_token"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "app_id": {"type": "string", "title": "App ID"},
                    "app_secret": {"type": "string", "title": "App Secret"},
                    "domain": {"type": "string", "enum": ["feishu", "lark"], "default": "feishu"},
                    "encrypt_key": {"type": "string", "title": "Encrypt Key"},
                    "verification_token": {"type": "string", "title": "Verification Token"},
                    "reply_in_thread": {"type": "boolean", "default": true},
                    "streaming": {"type": "boolean", "default": true},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "dingtalk",
            "DingTalk (钉钉)",
            json!({"enabled": false, "client_id": "", "client_secret": "", "webhook_url": "", "webhook_secret": "", "allow_from": []}),
            &["client_secret", "webhook_secret"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "client_id": {"type": "string", "title": "Client ID (AppKey)"},
                    "client_secret": {"type": "string", "title": "Client Secret (AppSecret)"},
                    "webhook_url": {"type": "string", "title": "Robot Webhook URL"},
                    "webhook_secret": {"type": "string", "title": "Webhook Signing Secret"},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "wecom",
            "WeCom (企业微信)",
            json!({"enabled": false, "bot_id": "", "corp_id": "", "agent_id": "", "secret": "", "token": "", "encoding_aes_key": "", "welcome_message": "", "allow_from": []}),
            &["secret", "token", "encoding_aes_key"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "bot_id": {"type": "string", "title": "AI Bot ID (WebSocket Long Connection)"},
                    "corp_id": {"type": "string", "title": "Corp ID (Self-Built App)"},
                    "agent_id": {"type": "string", "title": "Agent ID"},
                    "secret": {"type": "string", "title": "Bot Secret / App Secret"},
                    "token": {"type": "string"},
                    "encoding_aes_key": {"type": "string"},
                    "welcome_message": {"type": "string"},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "qq",
            "QQ Bot",
            json!({"enabled": false, "app_id": "", "secret": "", "sandbox": false, "msg_format": "plain", "allow_from": []}),
            &["secret"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "app_id": {"type": "string"},
                    "secret": {"type": "string"},
                    "sandbox": {"type": "boolean", "default": false},
                    "msg_format": {"type": "string", "enum": ["plain", "markdown"], "default": "plain"},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "weixin",
            "WeChat (个人微信 QR)",
            json!({"enabled": false, "bot_token": "", "base_url": "https://ilinkai.weixin.qq.com", "route_tag": "", "bridge_url": "", "allow_from": []}),
            &["bot_token"],
            json!({
                "type": "object",
                "properties": {
                    "enabled": {"type": "boolean", "default": false},
                    "bot_token": {"type": "string", "title": "iLink Bot Token (auto-filled after QR scan)"},
                    "base_url": {"type": "string", "default": "https://ilinkai.weixin.qq.com"},
                    "route_tag": {"type": "string"},
                    "bridge_url": {"type": "string"},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": []}
                }
            }),
        ),
        (
            "agent_wechat",
            "Agent WeChat (微信小号全模态 Sidecar)",
            json!({
                "enabled": false,
                "hub_url": "http://127.0.0.1:6174",
                "hub_token": "",
                "wechat_account_id": "",
                "account_mode": "dual_bot",
                "require_allowlist": true,
                "allow_from": [],
                "allowed_groups": [],
                "group_require_mention": true,
                "voice_transcript_mode": "wechat_native",
                "voice_reply_mode": "match_voice",
                "tts_voice": "zh-CN-XiaoxiaoNeural",
                "kb_ingest_mode": "confirm",
                "default_kb_name": "",
                "image_caption_debounce_ms": 2500,
                "max_file_mb": 50
            }),
            &["hub_token"],
            json!({
                "type": "object",
                "description": "Connect to a local or private `wx serve` daemon (unofficial personal-use client; strongly recommended to use a dedicated secondary WeChat account with a read/send/media scoped token).",
                "properties": {
                    "enabled": {"type": "boolean", "default": false, "title": "Enable Agent WeChat"},
                    "hub_url": {"type": "string", "default": "http://127.0.0.1:6174", "title": "wx serve Hub URL"},
                    "hub_token": {"type": "string", "title": "Scoped API Token (read/send/media, no admin)"},
                    "wechat_account_id": {"type": "string", "title": "WeChat Account ID (leave blank to auto-detect)"},
                    "account_mode": {"type": "string", "enum": ["dual_bot", "single_self"], "default": "dual_bot", "title": "Account Mode"},
                    "require_allowlist": {"type": "boolean", "default": true, "title": "Fail-Closed Allowlist (Recommended)"},
                    "allow_from": {"type": "array", "items": {"type": "string"}, "default": [], "title": "Allowed WeChat IDs (wxid_*)"},
                    "allowed_groups": {"type": "array", "items": {"type": "string"}, "default": [], "title": "Allowed Groups (*@chatroom, Phase B)"},
                    "group_require_mention": {"type": "boolean", "default": true, "title": "Require @mention in Groups"},
                    "voice_transcript_mode": {"type": "string", "enum": ["wechat_native", "wav_only"], "default": "wechat_native", "title": "Voice Transcription Mode"},
                    "voice_reply_mode": {"type": "string", "enum": ["off", "match_voice", "always"], "default": "match_voice", "title": "TTS Voice Note Reply Mode"},
                    "tts_voice": {"type": "string", "default": "zh-CN-XiaoxiaoNeural", "title": "Edge TTS Voice"},
                    "kb_ingest_mode": {"type": "string", "enum": ["confirm", "auto", "command_only"], "default": "confirm", "title": "File/Article KB Import Mode"},
                    "default_kb_name": {"type": "string", "title": "Default Knowledge Base Name"},
                    "image_caption_debounce_ms": {"type": "integer", "default": 2500, "title": "Image + Caption Merge Window (ms)"},
                    "max_file_mb": {"type": "integer", "default": 50, "title": "Max Auto-Download Warning Size (MiB)"}
                }
            }),
        ),
    ];

    let mut out = Map::new();
    for (name, display_name, default_cfg, secrets, schema) in specs {
        out.insert(
            (*name).to_string(),
            json!({
                "name": name,
                "display_name": display_name,
                "available": true,
                "native_rust": true,
                "default_config": default_cfg,
                "secret_fields": secrets,
                "json_schema": schema,
            }),
        );
    }
    out
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum FeishuEventOutcome {
    UrlVerification { challenge: String },
    Message(InboundMessage),
    Ignored,
}

#[derive(Debug, Clone)]
pub struct DomesticImClient {
    http: reqwest::Client,
}

impl DomesticImClient {
    pub fn new() -> Result<Self, PartnerError> {
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?;
        Ok(Self { http })
    }

    // ── Feishu / Lark Open API ───────────────────────────────────────────

    pub async fn feishu_tenant_access_token(
        &self,
        api_base: &str,
        app_id: &str,
        app_secret: &str,
    ) -> Result<String, PartnerError> {
        let url = format!(
            "{}/open-apis/auth/v3/tenant_access_token/internal",
            api_base.trim_end_matches('/')
        );
        let val: Value = self
            .http
            .post(&url)
            .json(&json!({ "app_id": app_id, "app_secret": app_secret }))
            .send()
            .await?
            .json()
            .await?;
        if val.get("code").and_then(Value::as_i64) != Some(0) {
            return Err(PartnerError::Channel(format!("Feishu token error: {val}")));
        }
        val.get("tenant_access_token")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| PartnerError::Channel("Missing tenant_access_token".into()))
    }

    pub async fn feishu_send_text(
        &self,
        api_base: &str,
        tenant_token: &str,
        receive_id_type: &str,
        receive_id: &str,
        text: &str,
    ) -> Result<OutboundReceipt, PartnerError> {
        let url = format!(
            "{}/open-apis/im/v1/messages?receive_id_type={receive_id_type}",
            api_base.trim_end_matches('/')
        );
        let content = json!({ "text": text }).to_string();
        let val: Value = self
            .http
            .post(&url)
            .bearer_auth(tenant_token)
            .json(&json!({
                "receive_id": receive_id,
                "msg_type": "text",
                "content": content,
            }))
            .send()
            .await?
            .json()
            .await?;
        if val.get("code").and_then(Value::as_i64) != Some(0) {
            return Err(PartnerError::Channel(format!("Feishu send error: {val}")));
        }
        Ok(OutboundReceipt {
            channel: "feishu".to_string(),
            ok: true,
            external_message_id: val["data"]["message_id"].as_str().unwrap_or("").to_string(),
        })
    }

    pub fn feishu_parse_callback(
        payload: &Value,
        expected_verification_token: Option<&str>,
    ) -> Result<FeishuEventOutcome, PartnerError> {
        if let Some(expected) = expected_verification_token
            && !expected.is_empty()
        {
            let got = payload
                .get("token")
                .or_else(|| payload.get("header").and_then(|h| h.get("token")))
                .and_then(Value::as_str)
                .unwrap_or("");
            if got != expected {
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
            return Ok(FeishuEventOutcome::UrlVerification { challenge });
        }
        if let Some(ev) = payload.get("event")
            && let Some(msg) = ev.get("message")
        {
            let raw_content = msg.get("content").and_then(Value::as_str).unwrap_or("");
            let text = serde_json::from_str::<Value>(raw_content)
                .ok()
                .and_then(|v| v.get("text").and_then(Value::as_str).map(str::to_string))
                .unwrap_or_else(|| raw_content.to_string());
            if text.trim().is_empty() {
                return Ok(FeishuEventOutcome::Ignored);
            }
            let sender = ev["sender"]["sender_id"]["open_id"]
                .as_str()
                .unwrap_or("")
                .to_string();
            let chat_id = msg["chat_id"].as_str().unwrap_or("").to_string();
            let msg_id = msg["message_id"].as_str().unwrap_or("").to_string();
            return Ok(FeishuEventOutcome::Message(InboundMessage {
                channel: "feishu".to_string(),
                sender_id: sender,
                chat_id,
                text: text.trim().to_string(),
                message_id: msg_id,
            }));
        }
        Ok(FeishuEventOutcome::Ignored)
    }

    // ── DingTalk Webhook / Callback Signing ──────────────────────────────

    /// Compute DingTalk HMAC-SHA256 Base64 signature over `"{timestamp_ms}\n{secret}"`.
    pub fn dingtalk_compute_sign(timestamp_ms: i64, secret: &str) -> Result<String, PartnerError> {
        let mut mac = HmacSha256::new_from_slice(secret.as_bytes())
            .map_err(|e| PartnerError::Channel(e.to_string()))?;
        mac.update(format!("{timestamp_ms}\n{secret}").as_bytes());
        let bytes = mac.finalize().into_bytes();
        Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
    }

    pub async fn dingtalk_send_webhook(
        &self,
        webhook_url: &str,
        secret: Option<&str>,
        text: &str,
    ) -> Result<OutboundReceipt, PartnerError> {
        let mut url = webhook_url.to_string();
        if let Some(sec) = secret
            && !sec.is_empty()
        {
            let ts = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0);
            let sig = Self::dingtalk_compute_sign(ts, sec)?;
            let encoded_sig = percent_encode_query(&sig);
            let sep = if url.contains('?') { '&' } else { '?' };
            url.push_str(&format!("{sep}timestamp={ts}&sign={encoded_sig}"));
        }
        let val: Value = self
            .http
            .post(&url)
            .json(&json!({ "msgtype": "text", "text": { "content": text } }))
            .send()
            .await?
            .json()
            .await?;
        if val.get("errcode").and_then(Value::as_i64) != Some(0) {
            return Err(PartnerError::Channel(format!("DingTalk send error: {val}")));
        }
        Ok(OutboundReceipt {
            channel: "dingtalk".to_string(),
            ok: true,
            external_message_id: String::new(),
        })
    }

    // ── WeCom (企业微信) ─────────────────────────────────────────────────

    pub fn wecom_verify_signature(
        token: &str,
        timestamp: &str,
        nonce: &str,
        msg_encrypt: &str,
        expected_signature: &str,
    ) -> bool {
        let mut parts = [token, timestamp, nonce, msg_encrypt];
        parts.sort_unstable();
        let joined = parts.concat();
        let digest = Sha1::digest(joined.as_bytes());
        let mut hex = String::with_capacity(40);
        for b in digest {
            hex.push_str(&format!("{b:02x}"));
        }
        hex.eq_ignore_ascii_case(expected_signature)
    }

    pub async fn wecom_get_token(
        &self,
        api_base: &str,
        corp_id: &str,
        corp_secret: &str,
    ) -> Result<String, PartnerError> {
        let url = format!(
            "{}/cgi-bin/gettoken?corpid={corp_id}&corpsecret={corp_secret}",
            api_base.trim_end_matches('/')
        );
        let val: Value = self.http.get(&url).send().await?.json().await?;
        if val.get("errcode").and_then(Value::as_i64) != Some(0) {
            return Err(PartnerError::Channel(format!("WeCom token error: {val}")));
        }
        val.get("access_token")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| PartnerError::Channel("Missing WeCom access_token".into()))
    }

    pub async fn wecom_send_text(
        &self,
        api_base: &str,
        access_token: &str,
        agent_id: i64,
        to_user: &str,
        content: &str,
    ) -> Result<OutboundReceipt, PartnerError> {
        let url = format!(
            "{}/cgi-bin/message/send?access_token={access_token}",
            api_base.trim_end_matches('/')
        );
        let val: Value = self
            .http
            .post(&url)
            .json(&json!({
                "touser": to_user,
                "msgtype": "text",
                "agentid": agent_id,
                "text": { "content": content },
            }))
            .send()
            .await?
            .json()
            .await?;
        if val.get("errcode").and_then(Value::as_i64) != Some(0) {
            return Err(PartnerError::Channel(format!("WeCom send error: {val}")));
        }
        Ok(OutboundReceipt {
            channel: "wecom".to_string(),
            ok: true,
            external_message_id: val
                .get("msgid")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        })
    }

    // ── QQ Bot OpenAPI v2 ────────────────────────────────────────────────

    pub async fn qq_get_access_token(
        &self,
        auth_base: &str,
        app_id: &str,
        client_secret: &str,
    ) -> Result<String, PartnerError> {
        let url = format!("{}/app/getAppAccessToken", auth_base.trim_end_matches('/'));
        let val: Value = self
            .http
            .post(&url)
            .json(&json!({ "appId": app_id, "clientSecret": client_secret }))
            .send()
            .await?
            .json()
            .await?;
        val.get("access_token")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| PartnerError::Channel(format!("QQ token error: {val}")))
    }

    pub async fn qq_send_group_message(
        &self,
        api_base: &str,
        access_token: &str,
        group_openid: &str,
        content: &str,
    ) -> Result<OutboundReceipt, PartnerError> {
        let url = format!(
            "{}/v2/groups/{group_openid}/messages",
            api_base.trim_end_matches('/')
        );
        let resp = self
            .http
            .post(&url)
            .header("Authorization", format!("QQBot {access_token}"))
            .json(&json!({ "content": content, "msg_type": 0 }))
            .send()
            .await?;
        if !resp.status().is_success() {
            return Err(PartnerError::Channel(format!(
                "QQ send message HTTP {}",
                resp.status()
            )));
        }
        let val: Value = resp.json().await?;
        Ok(OutboundReceipt {
            channel: "qq".to_string(),
            ok: true,
            external_message_id: val
                .get("id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
        })
    }
}

// ── Weixin QR Login State Machine ────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WeixinQrStatus {
    Pending,
    Scanned,
    Confirmed,
    Expired,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WeixinQrSession {
    pub session_id: String,
    pub partner_id: String,
    pub qr_url: String,
    pub status: WeixinQrStatus,
    pub created_at: u64,
    pub expires_at: u64,
}

#[derive(Debug, Clone, Default)]
pub struct WeixinQrSessionManager {
    sessions: Arc<Mutex<HashMap<String, WeixinQrSession>>>,
}

impl WeixinQrSessionManager {
    pub fn start_session(&self, partner_id: &str, qr_url: &str, ttl_secs: u64) -> WeixinQrSession {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let sess = WeixinQrSession {
            session_id: format!("wxqr_{}", uuid::Uuid::new_v4().simple()),
            partner_id: partner_id.to_string(),
            qr_url: qr_url.to_string(),
            status: WeixinQrStatus::Pending,
            created_at: now,
            expires_at: now + ttl_secs.max(30),
        };
        if let Ok(mut map) = self.sessions.lock() {
            map.insert(sess.session_id.clone(), sess.clone());
        }
        sess
    }

    pub fn poll(&self, session_id: &str) -> Option<WeixinQrSession> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        let mut map = self.sessions.lock().ok()?;
        let s = map.get_mut(session_id)?;
        if now >= s.expires_at && s.status != WeixinQrStatus::Confirmed {
            s.status = WeixinQrStatus::Expired;
        }
        Some(s.clone())
    }

    pub fn mark_confirmed(&self, session_id: &str) -> bool {
        if let Ok(mut map) = self.sessions.lock()
            && let Some(s) = map.get_mut(session_id)
        {
            s.status = WeixinQrStatus::Confirmed;
            return true;
        }
        false
    }
}

fn percent_encode_query(s: &str) -> String {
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
    use axum::routing::{get, post};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn exercises_m09_feishu_dingtalk_wecom_qq_and_weixin_qr() {
        assert_eq!(domestic_channel_schemas().len(), 6);

        let app = Router::new()
            .route(
                "/open-apis/auth/v3/tenant_access_token/internal",
                post(|| async {
                    axum::Json(json!({"code": 0, "tenant_access_token": "t-feishu-1"}))
                }),
            )
            .route(
                "/open-apis/im/v1/messages",
                post(|| async { axum::Json(json!({"code": 0, "data": {"message_id": "om_123"}})) }),
            )
            .route(
                "/dingtalk/send",
                post(|| async { axum::Json(json!({"errcode": 0, "errmsg": "ok"})) }),
            )
            .route(
                "/cgi-bin/gettoken",
                get(|| async { axum::Json(json!({"errcode": 0, "access_token": "wc-tok-1"})) }),
            )
            .route(
                "/cgi-bin/message/send",
                post(|| async { axum::Json(json!({"errcode": 0, "msgid": "wc_msg_9"})) }),
            )
            .route(
                "/app/getAppAccessToken",
                post(|| async {
                    axum::Json(json!({"access_token": "qq-tok-1", "expires_in": 7200}))
                }),
            )
            .route(
                "/v2/groups/g1/messages",
                post(|| async { axum::Json(json!({"id": "qq_m_5"})) }),
            );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let base = format!("http://{addr}");
        let client = DomesticImClient::new().unwrap();

        // 1. Feishu token + message + callback challenge/message parsing
        let f_tok = client
            .feishu_tenant_access_token(&base, "cli_a", "sec_a")
            .await
            .unwrap();
        assert_eq!(f_tok, "t-feishu-1");
        let f_res = client
            .feishu_send_text(&base, &f_tok, "chat_id", "oc_1", "Hello Feishu")
            .await
            .unwrap();
        assert_eq!(f_res.external_message_id, "om_123");
        let chal = DomesticImClient::feishu_parse_callback(
            &json!({"type": "url_verification", "token": "vtok", "challenge": "c_ok"}),
            Some("vtok"),
        )
        .unwrap();
        assert!(
            matches!(chal, FeishuEventOutcome::UrlVerification { challenge } if challenge == "c_ok")
        );

        // 2. DingTalk HMAC-SHA256 signing + webhook send
        let dt_sig = DomesticImClient::dingtalk_compute_sign(1700000000000, "SEC123").unwrap();
        assert!(!dt_sig.is_empty());
        let dt_res = client
            .dingtalk_send_webhook(
                &format!("{base}/dingtalk/send"),
                Some("SEC123"),
                "Hi DingTalk",
            )
            .await
            .unwrap();
        assert!(dt_res.ok);

        // 3. WeCom SHA-1 signature + token + text send
        let mut parts = ["tok", "1700", "nonce1", "enc"];
        parts.sort_unstable();
        let digest = Sha1::digest(parts.concat().as_bytes());
        let mut sig = String::new();
        for b in digest {
            sig.push_str(&format!("{b:02x}"));
        }
        assert!(DomesticImClient::wecom_verify_signature(
            "tok", "1700", "nonce1", "enc", &sig
        ));
        let wc_tok = client.wecom_get_token(&base, "ww1", "sec1").await.unwrap();
        let wc_res = client
            .wecom_send_text(&base, &wc_tok, 1000002, "@all", "Hi WeCom")
            .await
            .unwrap();
        assert_eq!(wc_res.external_message_id, "wc_msg_9");

        // 4. QQ Bot token + group message
        let qq_tok = client
            .qq_get_access_token(&base, "1020", "sec")
            .await
            .unwrap();
        let qq_res = client
            .qq_send_group_message(&base, &qq_tok, "g1", "Hi QQ")
            .await
            .unwrap();
        assert_eq!(qq_res.external_message_id, "qq_m_5");

        // 5. Weixin QR state machine
        let qr_mgr = WeixinQrSessionManager::default();
        let sess = qr_mgr.start_session("p1", "https://weixin.qq.com/qr/1", 120);
        assert_eq!(
            qr_mgr.poll(&sess.session_id).unwrap().status,
            WeixinQrStatus::Pending
        );
        assert!(qr_mgr.mark_confirmed(&sess.session_id));
        assert_eq!(
            qr_mgr.poll(&sess.session_id).unwrap().status,
            WeixinQrStatus::Confirmed
        );
    }
}
