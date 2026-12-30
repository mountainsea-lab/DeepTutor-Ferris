//! Native Rust `AgentWechatAdapter` & `AgentWechatClient` (`Phase A`):
//! Pure-Rust HTTP REST + SSE sidecar adapter for `agent-wechat` (`wx serve`, v4.18.0+).
//!
//! Zero C/C++/OpenSSL/SQLCipher dependencies — communicates strictly with a local or private
//! `wx serve` daemon (default `http://127.0.0.1:6174`) using a minimum-scope Bearer token
//! (`read`, `send`, `media`, optional `login`).
//!
//! Features:
//! - Dual-account bot mode (`account_mode = "dual_bot"`) dropping `outgoing`/`local_send`/`catchup`
//! - Fail-closed `require_allowlist` gate surfacing blocked sender `wxid_*` in `setup_state`
//! - Resumable SSE event stream (`GET /v1/accounts/{a}/events/stream`) with persisted cursor & ack
//! - Voice note native WeChat transcription (`POST /messages/{id}/transcript`) + `voice_note_finished` wait
//! - Image download + configurable short caption-merge debounce window (Snap-to-Solve)
//! - Document file download (PDF/DOCX/PPTX/MD/TXT/CSV/XLSX/HTML) + Official Account article Markdown
//! - Idempotent outbound delivery (`POST /sends` with `Idempotency-Key`) for text, voice, image, file
//! - `account.connection(auth_required)` surfacing to Partner WebUI `setup_state` + login/QR helper

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use deeptutor_config::RuntimePaths;
use futures_util::StreamExt;
use reqwest::multipart::{Form, Part};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex as AsyncMutex;
use uuid::Uuid;

use crate::PartnerError;
use crate::adapter::{AdapterContext, AdapterFactory, BoxFuture, ChannelAdapter};
use crate::protocol::{
    AttachmentKind, ChannelAccountConfig, ChannelAttachment, ChannelCapabilities, InboundMessage,
    MessageContent, MessageReceipt, OutboundMessage, now_unix_secs, sanitize_metadata,
};
use crate::router::is_sender_allowed;

pub const DEFAULT_AGENT_WECHAT_HUB_URL: &str = "http://127.0.0.1:6174";
pub const HARD_MAX_FILE_BYTES: u64 = 200 * 1024 * 1024;
const DEFAULT_MAX_FILE_MB: u64 = 50;
const DEFAULT_DEBOUNCE_MS: u64 = 2_500;
const MAX_RECALLED_CACHE: usize = 512;

/// WeChat numeric message types emitted by `agent-wechat` `NativeMessage.type`.
pub const WX_MSG_TEXT: i64 = 1;
pub const WX_MSG_IMAGE: i64 = 3;
pub const WX_MSG_VOICE: i64 = 34;
pub const WX_MSG_VIDEO: i64 = 43;
pub const WX_MSG_APP: i64 = 49;

/// WeChat app message subtypes (`NativeMessage.appMessageType` when `type == 49`).
pub const WX_APP_LINK: i64 = 5;
pub const WX_APP_FILE: i64 = 6;
pub const WX_APP_QUOTE: i64 = 57;

/// Document extensions accepted for Knowledge Base ingestion.
const KB_DOC_EXTENSIONS: &[&str] = &[
    "pdf", "docx", "doc", "pptx", "ppt", "md", "markdown", "txt", "csv", "xlsx", "xls", "html",
    "htm",
];

/// Validate that `hub_url` is HTTPS or targets a loopback / private-network host so Bearer tokens
/// are never transmitted in plaintext over the public internet.
pub fn validate_hub_url(raw: &str) -> Result<String, PartnerError> {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return Ok(DEFAULT_AGENT_WECHAT_HUB_URL.to_string());
    }
    if trimmed.starts_with("https://") {
        return Ok(trimmed.to_string());
    }
    let Some(rest) = trimmed.strip_prefix("http://") else {
        return Err(PartnerError::Channel(format!(
            "agent_wechat hub_url must start with http:// or https://, got `{trimmed}`"
        )));
    };
    let authority = rest.split('/').next().unwrap_or("");
    let host = if authority.starts_with('[') {
        authority
            .split(']')
            .next()
            .unwrap_or("")
            .trim_start_matches('[')
    } else {
        authority.split(':').next().unwrap_or("")
    }
    .to_ascii_lowercase();

    let allowed_plain = host == "127.0.0.1"
        || host == "localhost"
        || host == "::1"
        || host == "agent-wechat"
        || host.ends_with(".local")
        || host.starts_with("10.")
        || host.starts_with("192.168.")
        || is_rfc1918_172(&host);

    if !allowed_plain {
        return Err(PartnerError::Channel(format!(
            "Refusing plaintext http:// agent_wechat hub_url for non-local host `{host}`; use https:// or loopback/LAN."
        )));
    }
    Ok(trimmed.to_string())
}

fn is_rfc1918_172(host: &str) -> bool {
    let mut parts = host.split('.');
    if parts.next() != Some("172") {
        return false;
    }
    let Some(second) = parts.next().and_then(|s| s.parse::<u8>().ok()) else {
        return false;
    };
    (16..=31).contains(&second)
}

/// Sanitize a filename from untrusted WeChat metadata so it can never traverse directories.
pub fn sanitize_filename(raw: &str, fallback: &str) -> String {
    let base = raw
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or("")
        .trim()
        .replace('\0', "");
    let cleaned: String = base
        .chars()
        .map(|c| {
            if c.is_control() || matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') {
                '_'
            } else {
                c
            }
        })
        .collect();
    let trimmed = cleaned.trim().trim_matches('.');
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        fallback.to_string()
    } else {
        trimmed.chars().take(160).collect()
    }
}

pub fn is_kb_document_filename(name: &str) -> bool {
    let ext = Path::new(name)
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase();
    KB_DOC_EXTENSIONS.contains(&ext.as_str())
}

fn infer_mime_from_path(path: &Path) -> &'static str {
    match path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" => "audio/ogg",
        "m4a" => "audio/mp4",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "webp" => "image/webp",
        "gif" => "image/gif",
        "pdf" => "application/pdf",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "md" | "markdown" => "text/markdown",
        "txt" => "text/plain",
        "mp4" => "video/mp4",
        _ => "application/octet-stream",
    }
}

fn ext_from_mime(mime: &str, default_ext: &str) -> &'static str {
    let lower = mime.to_ascii_lowercase();
    if lower.contains("png") {
        "png"
    } else if lower.contains("jpeg") || lower.contains("jpg") {
        "jpg"
    } else if lower.contains("webp") {
        "webp"
    } else if lower.contains("gif") {
        "gif"
    } else if lower.contains("pdf") {
        "pdf"
    } else if lower.contains("wav") {
        "wav"
    } else if lower.contains("mpeg") || lower.contains("mp3") {
        "mp3"
    } else {
        match default_ext {
            "png" => "png",
            "jpg" => "jpg",
            "pdf" => "pdf",
            "wav" => "wav",
            "md" => "md",
            _ => "bin",
        }
    }
}

// ── Reusable Stateless HTTP Client (used by adapter & WebUI proxy routes) ───

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentWechatAccountStatus {
    pub account_id: String,
    pub connected: bool,
    pub authentication: String,
    pub connection: String,
    pub raw: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentWechatLoginOperation {
    pub id: String,
    pub state: String,
    pub qr_available: bool,
    pub raw: Value,
}

/// Pure-Rust HTTP client wrapping `agent-wechat` (`wx serve`) REST routes.
#[derive(Debug, Clone)]
pub struct AgentWechatClient {
    hub_url: String,
    token: String,
    http: reqwest::Client,
    stream_http: reqwest::Client,
}

impl AgentWechatClient {
    pub fn new(hub_url: &str, token: &str) -> Result<Self, PartnerError> {
        let validated = validate_hub_url(hub_url)?;
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(65))
            .build()?;
        let stream_http = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(15))
            .build()?;
        Ok(Self {
            hub_url: validated,
            token: token.trim().to_string(),
            http,
            stream_http,
        })
    }

    pub fn hub_url(&self) -> &str {
        &self.hub_url
    }

    fn auth(&self, req: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
        if self.token.is_empty() {
            req
        } else {
            req.bearer_auth(&self.token)
        }
    }

    /// List accounts visible to this token (`GET /v1/accounts`).
    pub async fn list_accounts(&self) -> Result<Vec<Value>, PartnerError> {
        let url = format!("{}/v1/accounts", self.hub_url);
        let resp = self.auth(self.http.get(&url)).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(PartnerError::Channel(format!(
                "agent_wechat GET /v1/accounts HTTP {status}: {body}"
            )));
        }
        let val: Value = resp.json().await?;
        if let Some(arr) = val.as_array() {
            return Ok(arr.clone());
        }
        for key in ["accounts", "items", "data"] {
            if let Some(arr) = val.get(key).and_then(Value::as_array) {
                return Ok(arr.clone());
            }
        }
        Ok(Vec::new())
    }

    /// Resolve an explicit `account_id`, or pick the first account when omitted.
    pub async fn resolve_account_id(&self, configured: &str) -> Result<String, PartnerError> {
        let trimmed = configured.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
        let accounts = self.list_accounts().await?;
        for acc in accounts {
            if let Some(id) = acc
                .get("id")
                .or_else(|| acc.get("accountId"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return Ok(id.to_string());
            }
        }
        Err(PartnerError::Channel(
            "No WeChat account found on wx serve. Set `wechat_account_id` or create an account via `wx auth login`."
                .into(),
        ))
    }

    /// Inspect account connection & login status (`GET /v1/accounts/{a}`).
    pub async fn get_account_status(
        &self,
        account_id: &str,
    ) -> Result<AgentWechatAccountStatus, PartnerError> {
        let url = format!("{}/v1/accounts/{account_id}", self.hub_url);
        let resp = self.auth(self.http.get(&url)).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(PartnerError::Channel(format!(
                "agent_wechat GET /v1/accounts/{account_id} HTTP {status}: {body}"
            )));
        }
        let raw: Value = resp.json().await?;
        let authentication = raw
            .get("authentication")
            .or_else(|| raw.pointer("/status/authentication"))
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        let connection = raw
            .get("connection")
            .or_else(|| raw.pointer("/status/connection"))
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_string();
        let connected = matches!(
            connection.to_ascii_lowercase().as_str(),
            "connected" | "online" | "ready" | "active"
        ) || matches!(
            authentication.to_ascii_lowercase().as_str(),
            "logged_in" | "authenticated"
        );
        Ok(AgentWechatAccountStatus {
            account_id: account_id.to_string(),
            connected,
            authentication,
            connection,
            raw,
        })
    }

    /// Trigger QR/saved-device login (`POST /v1/accounts/{a}/auth/login`, requires `login` scope).
    pub async fn start_login(
        &self,
        account_id: &str,
        force_qr: bool,
    ) -> Result<AgentWechatLoginOperation, PartnerError> {
        let url = format!("{}/v1/accounts/{account_id}/auth/login", self.hub_url);
        let body = json!({
            "allowQr": true,
            "forceQr": force_qr,
            "strategy": if force_qr { "qr" } else { "auto" },
        });
        let resp = self.auth(self.http.post(&url)).json(&body).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(PartnerError::Channel(format!(
                "agent_wechat auth/login HTTP {status}: {text}"
            )));
        }
        let raw: Value = resp.json().await?;
        Ok(parse_login_operation(raw))
    }

    /// Poll a login or account operation (`GET /v1/accounts/{a}/account-operations/{id}`).
    pub async fn get_operation(
        &self,
        account_id: &str,
        op_id: &str,
    ) -> Result<AgentWechatLoginOperation, PartnerError> {
        let url = format!(
            "{}/v1/accounts/{account_id}/account-operations/{op_id}",
            self.hub_url
        );
        let resp = self.auth(self.http.get(&url)).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(PartnerError::Channel(format!(
                "agent_wechat get_operation HTTP {status}: {text}"
            )));
        }
        let raw: Value = resp.json().await?;
        Ok(parse_login_operation(raw))
    }

    /// Fetch the current login QR image as raw PNG bytes (`GET /account-operations/{id}/qr`).
    pub async fn fetch_login_qr_png(
        &self,
        account_id: &str,
        op_id: &str,
    ) -> Result<Vec<u8>, PartnerError> {
        let url = format!(
            "{}/v1/accounts/{account_id}/account-operations/{op_id}/qr",
            self.hub_url
        );
        let resp = self.auth(self.http.get(&url)).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(PartnerError::Channel(format!(
                "agent_wechat login QR HTTP {status}: {text}"
            )));
        }
        Ok(resp.bytes().await?.to_vec())
    }

    /// Fetch a stored message (`GET /v1/accounts/{a}/messages/{id}`).
    pub async fn get_message(
        &self,
        account_id: &str,
        message_id: &str,
    ) -> Result<Value, PartnerError> {
        let url = format!(
            "{}/v1/accounts/{account_id}/messages/{message_id}",
            self.hub_url
        );
        let resp = self.auth(self.http.get(&url)).send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(PartnerError::Channel(format!(
                "agent_wechat get_message({message_id}) HTTP {status}: {body}"
            )));
        }
        Ok(resp.json().await?)
    }

    /// Request WeChat's native free voice transcription (`POST /v1/accounts/{a}/messages/{id}/transcript`).
    pub async fn transcribe_voice(
        &self,
        account_id: &str,
        message_id: &str,
    ) -> Result<Option<String>, PartnerError> {
        let url = format!(
            "{}/v1/accounts/{account_id}/messages/{message_id}/transcript",
            self.hub_url
        );
        let resp = self.auth(self.http.post(&url)).send().await?;
        if !resp.status().is_success() {
            return Ok(None);
        }
        let val: Value = resp.json().await.unwrap_or(Value::Null);
        let status = val.get("status").and_then(Value::as_str).unwrap_or("");
        let text = val
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if status == "done" && !text.is_empty() {
            Ok(Some(text))
        } else {
            Ok(None)
        }
    }

    /// Fetch an Official Account linked article as clean Markdown (`GET /messages/{id}/article`).
    pub async fn get_message_article(
        &self,
        account_id: &str,
        message_id: &str,
    ) -> Result<Option<Value>, PartnerError> {
        let url = format!(
            "{}/v1/accounts/{account_id}/messages/{message_id}/article",
            self.hub_url
        );
        let resp = self.auth(self.http.get(&url)).send().await?;
        if !resp.status().is_success() {
            return Ok(None);
        }
        let val: Value = resp.json().await.unwrap_or(Value::Null);
        let md = val
            .get("markdown")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim();
        if md.is_empty() {
            Ok(None)
        } else {
            Ok(Some(val))
        }
    }

    /// List media assets for a message (`GET /v1/accounts/{a}/messages/{id}/media`).
    pub async fn list_message_media(
        &self,
        account_id: &str,
        message_id: &str,
    ) -> Result<Vec<Value>, PartnerError> {
        let url = format!(
            "{}/v1/accounts/{account_id}/messages/{message_id}/media",
            self.hub_url
        );
        let resp = self.auth(self.http.get(&url)).send().await?;
        if !resp.status().is_success() {
            return Ok(Vec::new());
        }
        let val: Value = resp.json().await.unwrap_or(Value::Null);
        Ok(extract_media_assets_list(&val))
    }

    /// Trigger a server-owned media download and poll until bytes are available.
    pub async fn ensure_message_media_downloaded(
        &self,
        account_id: &str,
        message_id: &str,
        quality: &str,
        max_bytes: u64,
    ) -> Result<Option<(String, String, Vec<u8>)>, PartnerError> {
        let mut assets = self.list_message_media(account_id, message_id).await?;
        let mut chosen = pick_ready_asset(&assets, quality);

        if chosen.is_none() {
            // Check advertised size before asking wx serve to download huge files.
            for a in &assets {
                if let Some(adv) = a.get("advertisedByteLength").and_then(Value::as_u64)
                    && adv > HARD_MAX_FILE_BYTES
                {
                    return Err(PartnerError::Channel(format!(
                        "Attachment exceeds hard 200 MiB limit ({adv} bytes)"
                    )));
                }
            }
            let xfer_url = format!(
                "{}/v1/accounts/{account_id}/messages/{message_id}/media-transfers",
                self.hub_url
            );
            let req_body = json!({
                "messageId": message_id,
                "quality": quality,
            });
            let resp = self
                .auth(self.http.post(&xfer_url))
                .json(&req_body)
                .send()
                .await?;
            if resp.status().is_success() {
                let job: Value = resp.json().await.unwrap_or(Value::Null);
                if let Some(job_id) = job.get("id").and_then(Value::as_str) {
                    let deadline = Instant::now() + Duration::from_secs(45);
                    while Instant::now() < deadline {
                        let poll_url = format!(
                            "{}/v1/accounts/{account_id}/media-jobs/{job_id}",
                            self.hub_url
                        );
                        if let Ok(pr) = self.auth(self.http.get(&poll_url)).send().await
                            && pr.status().is_success()
                            && let Ok(jv) = pr.json::<Value>().await
                        {
                            let st = jv.get("state").and_then(Value::as_str).unwrap_or("");
                            if matches!(st, "available" | "accepted" | "completed") {
                                break;
                            }
                            if matches!(st, "failed" | "cancelled" | "expired" | "unsupported") {
                                return Ok(None);
                            }
                        }
                        tokio::time::sleep(Duration::from_millis(350)).await;
                    }
                }
                assets = self.list_message_media(account_id, message_id).await?;
                chosen = pick_ready_asset(&assets, quality);
            }
        }

        let Some(asset) = chosen else {
            return Ok(None);
        };
        let asset_id = asset
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let content_path = asset
            .get("contentUrl")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("/v1/accounts/{account_id}/media/{asset_id}/content"));
        let download_url =
            if content_path.starts_with("http://") || content_path.starts_with("https://") {
                content_path
            } else {
                format!("{}{}", self.hub_url, content_path)
            };

        let resp = self.auth(self.http.get(&download_url)).send().await?;
        if !resp.status().is_success() {
            return Ok(None);
        }
        if let Some(cl) = resp.content_length()
            && cl > max_bytes
        {
            return Err(PartnerError::Channel(format!(
                "Attachment size ({cl} bytes) exceeds configured limit ({max_bytes} bytes)"
            )));
        }
        let mime = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .or_else(|| {
                asset
                    .get("contentType")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_else(|| "application/octet-stream".to_string());
        let bytes = resp.bytes().await?.to_vec();
        if bytes.len() as u64 > max_bytes {
            return Err(PartnerError::Channel(format!(
                "Downloaded attachment ({} bytes) exceeds configured limit ({max_bytes} bytes)",
                bytes.len()
            )));
        }
        Ok(Some((asset_id, mime, bytes)))
    }

    /// Acknowledge consumer event cursor (`POST /v1/accounts/{a}/consumers/{consumer}/ack`).
    pub async fn ack_cursor(
        &self,
        account_id: &str,
        consumer: &str,
        cursor: &str,
    ) -> Result<(), PartnerError> {
        let url = format!(
            "{}/v1/accounts/{account_id}/consumers/{consumer}/ack",
            self.hub_url
        );
        let _ = self
            .auth(self.http.post(&url))
            .json(&json!({ "cursor": cursor }))
            .send()
            .await;
        Ok(())
    }

    /// Upload a local file to `POST /v1/accounts/{a}/uploads`, returning its `sourceId`.
    pub async fn upload_file(
        &self,
        account_id: &str,
        file_path: &Path,
        filename: &str,
        mime_type: &str,
    ) -> Result<String, PartnerError> {
        let bytes = fs::read(file_path)?;
        let mime = if mime_type.trim().is_empty() {
            infer_mime_from_path(file_path)
        } else {
            mime_type
        };
        let part = Part::bytes(bytes)
            .file_name(filename.to_string())
            .mime_str(mime)
            .map_err(|e| PartnerError::Channel(format!("Invalid upload MIME `{mime}`: {e}")))?;
        let form = Form::new().part("file", part);
        let url = format!("{}/v1/accounts/{account_id}/uploads", self.hub_url);
        let resp = self
            .auth(self.http.post(&url))
            .multipart(form)
            .send()
            .await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(PartnerError::Channel(format!(
                "agent_wechat upload HTTP {status}: {text}"
            )));
        }
        let val: Value = resp.json().await?;
        val.get("id")
            .or_else(|| val.get("sourceId"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| PartnerError::Channel(format!("agent_wechat upload missing id: {val}")))
    }

    /// Send a text message with mandatory `Idempotency-Key` (`POST /v1/accounts/{a}/sends`).
    pub async fn send_text(
        &self,
        account_id: &str,
        thread_id: &str,
        text: &str,
        quote_message_id: Option<&str>,
        idempotency_key: &str,
    ) -> Result<String, PartnerError> {
        let mut body = json!({
            "threadId": thread_id,
            "text": text,
        });
        if let Some(qid) = quote_message_id.filter(|s| !s.trim().is_empty()) {
            body["quote"] = json!({ "messageId": qid.trim() });
        }
        self.post_send(account_id, &body, idempotency_key).await
    }

    /// Send a previously uploaded media source (`voice`, `image`, `file`, `video`).
    pub async fn send_media(
        &self,
        account_id: &str,
        thread_id: &str,
        kind: &str,
        source_id: &str,
        idempotency_key: &str,
    ) -> Result<String, PartnerError> {
        let mut body = json!({
            "kind": kind,
            "threadId": thread_id,
            "sourceId": source_id,
        });
        if kind == "image" {
            body["imageQuality"] = json!("standard");
        }
        self.post_send(account_id, &body, idempotency_key).await
    }

    async fn post_send(
        &self,
        account_id: &str,
        body: &Value,
        idempotency_key: &str,
    ) -> Result<String, PartnerError> {
        let url = format!("{}/v1/accounts/{account_id}/sends", self.hub_url);
        let resp = self
            .auth(self.http.post(&url))
            .header("Idempotency-Key", idempotency_key)
            .json(body)
            .send()
            .await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let text = resp.text().await.unwrap_or_default();
            return Err(PartnerError::Channel(format!(
                "agent_wechat POST /sends HTTP {status}: {text}"
            )));
        }
        let val: Value = resp.json().await.unwrap_or(json!({}));
        let id = val
            .get("id")
            .or_else(|| val.get("serverId"))
            .or_else(|| val.get("serverMessageId"))
            .and_then(Value::as_str)
            .unwrap_or(idempotency_key)
            .to_string();
        Ok(id)
    }

    /// Open the live SSE event stream (`GET /v1/accounts/{a}/events/stream`).
    pub async fn open_event_stream(
        &self,
        account_id: &str,
        last_cursor: Option<&str>,
    ) -> Result<reqwest::Response, PartnerError> {
        let url = match last_cursor.filter(|s| !s.trim().is_empty()) {
            Some(c) => format!(
                "{}/v1/accounts/{account_id}/events/stream?after={c}",
                self.hub_url
            ),
            None => format!(
                "{}/v1/accounts/{account_id}/events/stream?newest=true",
                self.hub_url
            ),
        };
        let mut req = self
            .auth(self.stream_http.get(&url))
            .header("Accept", "text/event-stream");
        if let Some(c) = last_cursor.filter(|s| !s.trim().is_empty()) {
            req = req.header("Last-Event-ID", c);
        }
        let resp = req.send().await?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(PartnerError::Channel(format!(
                "agent_wechat SSE HTTP {status}: {body}"
            )));
        }
        Ok(resp)
    }
}

fn parse_login_operation(raw: Value) -> AgentWechatLoginOperation {
    let id = raw
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let state = raw
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string();
    let qr_available = state == "awaiting_scan"
        || raw
            .pointer("/result/qrAvailable")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        || raw
            .pointer("/result/qrUrl")
            .and_then(Value::as_str)
            .is_some_and(|s| !s.is_empty());
    AgentWechatLoginOperation {
        id,
        state,
        qr_available,
        raw,
    }
}

fn extract_media_assets_list(val: &Value) -> Vec<Value> {
    if let Some(arr) = val.as_array() {
        return arr.clone();
    }
    for key in ["assets", "items", "media", "copies"] {
        if let Some(arr) = val.get(key).and_then(Value::as_array) {
            return arr.clone();
        }
    }
    if val.is_object() && val.get("id").is_some() {
        return vec![val.clone()];
    }
    Vec::new()
}

fn pick_ready_asset(assets: &[Value], preferred_quality: &str) -> Option<Value> {
    let ready: Vec<&Value> = assets
        .iter()
        .filter(|a| {
            a.get("contentUrl")
                .and_then(Value::as_str)
                .is_some_and(|u| !u.trim().is_empty())
        })
        .collect();
    if ready.is_empty() {
        return None;
    }
    if let Some(exact) = ready.iter().find(|a| {
        a.get("actualVariant")
            .and_then(Value::as_str)
            .is_some_and(|v| v.eq_ignore_ascii_case(preferred_quality))
    }) {
        return Some((*exact).clone());
    }
    for fallback in ["original", "standard", "normal", "best"] {
        if let Some(found) = ready.iter().find(|a| {
            a.get("actualVariant")
                .and_then(Value::as_str)
                .is_some_and(|v| v.eq_ignore_ascii_case(fallback))
        }) {
            return Some((*found).clone());
        }
    }
    Some(ready[0].clone())
}

// ── Pending Image Caption Merge Buffer ─────────────────────────────────────

struct PendingImageEntry {
    message_id: String,
    sender_id: String,
    thread_id: String,
    is_group: bool,
    attachments: Vec<ChannelAttachment>,
    generation: u64,
}

// ── AgentWechatAdapter (ChannelAdapter Implementation) ─────────────────────

pub struct AgentWechatAdapter {
    partner_id: String,
    account_id: String,
    configured_wechat_account: String,
    resolved_wechat_account: Arc<Mutex<Option<String>>>,
    client: AgentWechatClient,
    account_mode: String,
    require_allowlist: bool,
    allow_from: Vec<String>,
    allowed_groups: Vec<String>,
    voice_transcript_mode: String,
    image_caption_debounce_ms: u64,
    max_file_bytes: u64,
    inbox_dir: PathBuf,
    cursor_file: PathBuf,
    recalled_ids: Arc<Mutex<HashSet<String>>>,
    pending_images: Arc<AsyncMutex<HashMap<String, PendingImageEntry>>>,
}

impl AgentWechatAdapter {
    pub fn from_config(config: &ChannelAccountConfig) -> Result<Self, PartnerError> {
        let hub_url_raw = config.str_field("hub_url");
        let hub_url = if hub_url_raw.is_empty() {
            DEFAULT_AGENT_WECHAT_HUB_URL.to_string()
        } else {
            hub_url_raw
        };
        let hub_token = config.str_field("hub_token");
        let client = AgentWechatClient::new(&hub_url, &hub_token)?;

        let configured_wechat_account = config.str_field("wechat_account_id");
        let account_mode = {
            let m = config.str_field("account_mode").to_ascii_lowercase();
            if m == "single_self" {
                "single_self".to_string()
            } else {
                "dual_bot".to_string()
            }
        };
        let require_allowlist = config
            .raw
            .get("require_allowlist")
            .and_then(Value::as_bool)
            .unwrap_or(true);
        let allowed_groups = config
            .raw
            .get("allowed_groups")
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect()
            })
            .unwrap_or_default();
        let voice_transcript_mode = {
            let m = config.str_field("voice_transcript_mode");
            if m.is_empty() {
                "wechat_native".to_string()
            } else {
                m
            }
        };
        let image_caption_debounce_ms = config
            .raw
            .get("image_caption_debounce_ms")
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_DEBOUNCE_MS);
        let max_file_mb = config
            .raw
            .get("max_file_mb")
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_MAX_FILE_MB)
            .clamp(1, 200);
        let max_file_bytes = (max_file_mb * 1024 * 1024).min(HARD_MAX_FILE_BYTES);

        let base_dir = {
            let custom = config.str_field("staging_dir");
            if !custom.is_empty() {
                PathBuf::from(custom)
            } else {
                RuntimePaths::from_env()
                    .partners_dir()
                    .join(&config.partner_id)
            }
        };
        let inbox_dir = base_dir.join("inbox").join("agent_wechat");
        let cursor_file = base_dir.join("agent_wechat_cursor.txt");

        Ok(Self {
            partner_id: config.partner_id.clone(),
            account_id: config.account_id.clone(),
            configured_wechat_account,
            resolved_wechat_account: Arc::new(Mutex::new(None)),
            client,
            account_mode,
            require_allowlist,
            allow_from: config.allow_from.clone(),
            allowed_groups,
            voice_transcript_mode,
            image_caption_debounce_ms,
            max_file_bytes,
            inbox_dir,
            cursor_file,
            recalled_ids: Arc::new(Mutex::new(HashSet::new())),
            pending_images: Arc::new(AsyncMutex::new(HashMap::new())),
        })
    }

    fn load_cursor(&self) -> Option<String> {
        fs::read_to_string(&self.cursor_file)
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
    }

    fn save_cursor(&self, cursor: &str) {
        if cursor.trim().is_empty() {
            return;
        }
        if let Some(parent) = self.cursor_file.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let _ = fs::write(&self.cursor_file, cursor.trim());
    }

    async fn resolve_active_account(&self) -> Result<String, PartnerError> {
        if let Ok(guard) = self.resolved_wechat_account.lock()
            && let Some(ref id) = *guard
        {
            return Ok(id.clone());
        }
        let resolved = self
            .client
            .resolve_account_id(&self.configured_wechat_account)
            .await?;
        if let Ok(mut guard) = self.resolved_wechat_account.lock() {
            *guard = Some(resolved.clone());
        }
        Ok(resolved)
    }

    fn should_accept_event(&self, direction: &str, origin: &str) -> bool {
        if origin != "live" {
            return false;
        }
        if self.account_mode == "single_self" {
            direction == "outgoing" || direction == "incoming"
        } else {
            direction == "incoming"
        }
    }

    fn check_sender_authorized(
        &self,
        sender_id: &str,
        thread_id: &str,
        is_group: bool,
        ctx: &AdapterContext,
    ) -> bool {
        if is_group {
            if self.allowed_groups.is_empty() {
                return false;
            }
            if !is_sender_allowed(&self.allowed_groups, thread_id) {
                return false;
            }
        }
        if self.require_allowlist && self.allow_from.is_empty() {
            ctx.set_setup_state(
                "action_required",
                format!(
                    "Blocked message from `{sender_id}` (fail-closed allowlist). Add `{sender_id}` to `allow_from` in Partner channel settings to authorize."
                ),
                None,
            );
            return false;
        }
        if !self.allow_from.is_empty() && !is_sender_allowed(&self.allow_from, sender_id) {
            ctx.set_setup_state(
                "running",
                format!("Ignored unauthorized sender `{sender_id}` (not in allow_from)."),
                None,
            );
            return false;
        }
        true
    }

    fn mark_recalled(&self, message_id: &str) {
        if message_id.trim().is_empty() {
            return;
        }
        if let Ok(mut set) = self.recalled_ids.lock() {
            if set.len() >= MAX_RECALLED_CACHE {
                set.clear();
            }
            set.insert(message_id.to_string());
        }
    }

    fn is_recalled(&self, message_id: &str) -> bool {
        self.recalled_ids
            .lock()
            .map(|s| s.contains(message_id))
            .unwrap_or(false)
    }

    fn write_inbox_file(
        &self,
        msg_id: &str,
        suggested_name: &str,
        bytes: &[u8],
    ) -> Result<(PathBuf, String), PartnerError> {
        fs::create_dir_all(&self.inbox_dir)?;
        let safe_name = sanitize_filename(suggested_name, "attachment.bin");
        let short_id: String = msg_id
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
            .take(24)
            .collect();
        let prefix = if short_id.is_empty() {
            Uuid::new_v4().simple().to_string()[..10].to_string()
        } else {
            short_id
        };
        let disk_name = format!("{prefix}_{safe_name}");
        let path = self.inbox_dir.join(&disk_name);
        fs::write(&path, bytes)?;
        Ok((path, safe_name))
    }

    async fn handle_sse_event(
        &self,
        account_id: &str,
        event_kind: &str,
        event_data: &Value,
        ctx: &AdapterContext,
    ) {
        match event_kind {
            "account.connection" => {
                let state = event_data
                    .get("state")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                match state {
                    "auth_required" => {
                        ctx.set_setup_state(
                            "action_required",
                            "Agent WeChat session expired or requires QR login approval. Open Partner Settings to re-scan QR code.",
                            None,
                        );
                    }
                    "renewed" => {
                        ctx.mark_connected();
                        ctx.set_setup_state("connected", "Agent WeChat session active.", None);
                    }
                    "connection_unavailable" => {
                        ctx.mark_reconnecting("WeChat connection unavailable on wx serve");
                    }
                    _ => {}
                }
            }
            "message.recalled" => {
                if let Some(mid) = event_data.get("messageId").and_then(Value::as_str) {
                    self.mark_recalled(mid);
                    // Cancel any pending debounced image for this recalled message.
                    let mut pending = self.pending_images.lock().await;
                    pending.retain(|_, entry| entry.message_id != mid);
                }
            }
            "message.committed" => {
                let direction = event_data
                    .get("direction")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let origin = event_data
                    .get("origin")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if !self.should_accept_event(direction, origin) {
                    return;
                }
                let Some(message_id) = event_data
                    .get("messageId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.trim().is_empty())
                else {
                    return;
                };
                self.process_committed_message(account_id, message_id, ctx)
                    .await;
            }
            "message.updated" => {
                let change = event_data
                    .get("change")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let direction = event_data
                    .get("direction")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let origin = event_data
                    .get("origin")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if change == "voice_note_finished"
                    && self.should_accept_event(direction, origin)
                    && let Some(message_id) = event_data.get("messageId").and_then(Value::as_str)
                {
                    self.process_committed_message(account_id, message_id, ctx)
                        .await;
                }
            }
            _ => {}
        }
    }

    async fn process_committed_message(
        &self,
        account_id: &str,
        message_id: &str,
        ctx: &AdapterContext,
    ) {
        if self.is_recalled(message_id) {
            return;
        }
        let Ok(msg) = self.client.get_message(account_id, message_id).await else {
            return;
        };
        if self.is_recalled(message_id) {
            return;
        }

        let thread_id = msg
            .get("threadId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();
        if thread_id.is_empty() {
            return;
        }
        let is_group = thread_id.ends_with("@chatroom");
        let sender_id = msg
            .get("senderId")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&thread_id)
            .to_string();

        if !self.check_sender_authorized(&sender_id, &thread_id, is_group, ctx) {
            return;
        }

        let msg_type = msg.get("type").and_then(Value::as_i64).unwrap_or(0);
        let app_subtype = msg
            .get("appMessageType")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let body = msg
            .get("body")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_string();

        // Format quoted message context when present.
        let quote_prefix = format_quote_prefix(&msg);

        match msg_type {
            WX_MSG_TEXT => {
                if body.is_empty() {
                    return;
                }
                let text = format!("{quote_prefix}{body}");
                let merged_attachments = self.take_pending_images(&thread_id).await;
                let inbound = self.build_inbound(
                    message_id,
                    &sender_id,
                    &thread_id,
                    is_group,
                    text,
                    "text",
                    merged_attachments,
                );
                let _ = ctx.inbound_tx.send(inbound).await;
            }
            WX_MSG_VOICE => {
                // If WeChat reports an in-progress/unfinished voice recording, wait for voice_note_finished.
                if msg
                    .pointer("/voice/recording")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                {
                    return;
                }
                let mut transcript = None;
                if self.voice_transcript_mode != "wav_only" {
                    transcript = self
                        .client
                        .transcribe_voice(account_id, message_id)
                        .await
                        .ok()
                        .flatten();
                }
                let mut attachments = self.take_pending_images(&thread_id).await;
                if transcript.is_none()
                    && let Ok(Some((asset_id, mime, bytes))) = self
                        .client
                        .ensure_message_media_downloaded(
                            account_id,
                            message_id,
                            "normal",
                            self.max_file_bytes,
                        )
                        .await
                {
                    let ext = ext_from_mime(&mime, "wav");
                    if let Ok((path, filename)) =
                        self.write_inbox_file(message_id, &format!("voice.{ext}"), &bytes)
                    {
                        attachments.push(ChannelAttachment {
                            kind: AttachmentKind::Audio,
                            local_path: path.display().to_string(),
                            filename,
                            mime_type: mime,
                            size_bytes: bytes.len() as u64,
                            source_url: None,
                            asset_id: Some(asset_id),
                        });
                    }
                }
                if self.is_recalled(message_id) {
                    return;
                }
                let text = match transcript {
                    Some(t) => format!("{quote_prefix}{t}"),
                    None if !body.is_empty() => format!("{quote_prefix}{body}"),
                    None => format!("{quote_prefix}[语音消息未能识别出文字]"),
                };
                let inbound = self.build_inbound(
                    message_id,
                    &sender_id,
                    &thread_id,
                    is_group,
                    text,
                    "voice",
                    attachments,
                );
                let _ = ctx.inbound_tx.send(inbound).await;
            }
            WX_MSG_IMAGE => {
                let downloaded = self
                    .client
                    .ensure_message_media_downloaded(
                        account_id,
                        message_id,
                        "best",
                        self.max_file_bytes,
                    )
                    .await;
                let Ok(Some((asset_id, mime, bytes))) = downloaded else {
                    return;
                };
                let ext = ext_from_mime(&mime, "jpg");
                let Ok((path, filename)) =
                    self.write_inbox_file(message_id, &format!("photo.{ext}"), &bytes)
                else {
                    return;
                };
                let att = ChannelAttachment {
                    kind: AttachmentKind::Image,
                    local_path: path.display().to_string(),
                    filename,
                    mime_type: mime,
                    size_bytes: bytes.len() as u64,
                    source_url: None,
                    asset_id: Some(asset_id),
                };
                if self.image_caption_debounce_ms == 0 {
                    let inbound = self.build_inbound(
                        message_id,
                        &sender_id,
                        &thread_id,
                        is_group,
                        default_image_prompt(&quote_prefix),
                        "image",
                        vec![att],
                    );
                    let _ = ctx.inbound_tx.send(inbound).await;
                } else {
                    self.enqueue_debounced_image(
                        message_id,
                        &sender_id,
                        &thread_id,
                        is_group,
                        att,
                        quote_prefix,
                        ctx.clone(),
                    )
                    .await;
                }
            }
            WX_MSG_APP => match app_subtype {
                WX_APP_QUOTE => {
                    if body.is_empty() {
                        return;
                    }
                    let text = format!("{quote_prefix}{body}");
                    let merged_attachments = self.take_pending_images(&thread_id).await;
                    let inbound = self.build_inbound(
                        message_id,
                        &sender_id,
                        &thread_id,
                        is_group,
                        text,
                        "text",
                        merged_attachments,
                    );
                    let _ = ctx.inbound_tx.send(inbound).await;
                }
                WX_APP_LINK => {
                    let link_title = msg
                        .pointer("/link/title")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    let link_url = msg
                        .pointer("/link/url")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    let link_desc = msg
                        .pointer("/link/description")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();
                    let source_name = msg
                        .pointer("/link/sourceName")
                        .and_then(Value::as_str)
                        .unwrap_or("")
                        .trim();

                    if let Ok(Some(article)) = self
                        .client
                        .get_message_article(account_id, message_id)
                        .await
                    {
                        let title = article
                            .get("title")
                            .and_then(Value::as_str)
                            .filter(|s| !s.trim().is_empty())
                            .unwrap_or(if link_title.is_empty() {
                                "wechat_article"
                            } else {
                                link_title
                            });
                        let account_name = article
                            .get("accountName")
                            .and_then(Value::as_str)
                            .unwrap_or(source_name);
                        let author = article.get("author").and_then(Value::as_str).unwrap_or("");
                        let markdown = article
                            .get("markdown")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        let full_md = format!(
                            "---\ntitle: {}\nsource: wechat_official_account\naccount: {}\nauthor: {}\nurl: {}\nwechat_message_id: {}\n---\n\n# {}\n\n{}\n",
                            title, account_name, author, link_url, message_id, title, markdown
                        );
                        let md_filename = format!("{}.md", sanitize_filename(title, "article"));
                        if let Ok((path, filename)) =
                            self.write_inbox_file(message_id, &md_filename, full_md.as_bytes())
                        {
                            let att = ChannelAttachment {
                                kind: AttachmentKind::ArticleMarkdown,
                                local_path: path.display().to_string(),
                                filename: filename.clone(),
                                mime_type: "text/markdown".to_string(),
                                size_bytes: full_md.len() as u64,
                                source_url: if link_url.is_empty() {
                                    None
                                } else {
                                    Some(link_url.to_string())
                                },
                                asset_id: None,
                            };
                            let text = format!(
                                "{quote_prefix}[公众号文章] 《{title}》{}",
                                if account_name.is_empty() {
                                    String::new()
                                } else {
                                    format!("（来源：{account_name}）")
                                }
                            );
                            let inbound = self.build_inbound(
                                message_id,
                                &sender_id,
                                &thread_id,
                                is_group,
                                text,
                                "article",
                                vec![att],
                            );
                            let _ = ctx.inbound_tx.send(inbound).await;
                            return;
                        }
                    }

                    // Regular link card fallback.
                    let summary = if !link_title.is_empty() || !link_url.is_empty() {
                        format!("{quote_prefix}[链接卡片] {link_title}\n{link_desc}\n{link_url}")
                    } else if !body.is_empty() {
                        format!("{quote_prefix}{body}")
                    } else {
                        return;
                    };
                    let inbound = self.build_inbound(
                        message_id,
                        &sender_id,
                        &thread_id,
                        is_group,
                        summary,
                        "link",
                        Vec::new(),
                    );
                    let _ = ctx.inbound_tx.send(inbound).await;
                }
                WX_APP_FILE => {
                    let raw_name = msg
                        .pointer("/file/name")
                        .or_else(|| msg.get("fileName"))
                        .or_else(|| msg.pointer("/link/title"))
                        .and_then(Value::as_str)
                        .unwrap_or(&body)
                        .trim();
                    let suggested_name = if raw_name.is_empty() {
                        "document.pdf"
                    } else {
                        raw_name
                    };
                    match self
                        .client
                        .ensure_message_media_downloaded(
                            account_id,
                            message_id,
                            "best",
                            HARD_MAX_FILE_BYTES,
                        )
                        .await
                    {
                        Ok(Some((asset_id, mime, bytes))) => {
                            let Ok((path, filename)) =
                                self.write_inbox_file(message_id, suggested_name, &bytes)
                            else {
                                return;
                            };
                            let att = ChannelAttachment {
                                kind: AttachmentKind::File,
                                local_path: path.display().to_string(),
                                filename: filename.clone(),
                                mime_type: mime,
                                size_bytes: bytes.len() as u64,
                                source_url: None,
                                asset_id: Some(asset_id),
                            };
                            let text = format!("{quote_prefix}[文件] {filename}");
                            let inbound = self.build_inbound(
                                message_id,
                                &sender_id,
                                &thread_id,
                                is_group,
                                text,
                                "file",
                                vec![att],
                            );
                            let _ = ctx.inbound_tx.send(inbound).await;
                        }
                        Ok(None) => {}
                        Err(err) => {
                            let inbound = self.build_inbound(
                                message_id,
                                &sender_id,
                                &thread_id,
                                is_group,
                                format!("[文件下载受限] {suggested_name}: {err}"),
                                "file_error",
                                Vec::new(),
                            );
                            let _ = ctx.inbound_tx.send(inbound).await;
                        }
                    }
                }
                _ => {
                    if !body.is_empty() {
                        let inbound = self.build_inbound(
                            message_id,
                            &sender_id,
                            &thread_id,
                            is_group,
                            format!("{quote_prefix}{body}"),
                            "app",
                            Vec::new(),
                        );
                        let _ = ctx.inbound_tx.send(inbound).await;
                    }
                }
            },
            _ => {}
        }
    }

    async fn take_pending_images(&self, thread_id: &str) -> Vec<ChannelAttachment> {
        let mut guard = self.pending_images.lock().await;
        guard
            .remove(thread_id)
            .map(|entry| entry.attachments)
            .unwrap_or_default()
    }

    #[allow(clippy::too_many_arguments)]
    async fn enqueue_debounced_image(
        &self,
        message_id: &str,
        sender_id: &str,
        thread_id: &str,
        is_group: bool,
        att: ChannelAttachment,
        quote_prefix: String,
        ctx: AdapterContext,
    ) {
        let generation = {
            let mut guard = self.pending_images.lock().await;
            let entry = guard
                .entry(thread_id.to_string())
                .or_insert_with(|| PendingImageEntry {
                    message_id: message_id.to_string(),
                    sender_id: sender_id.to_string(),
                    thread_id: thread_id.to_string(),
                    is_group,
                    attachments: Vec::new(),
                    generation: 0,
                });
            entry.message_id = message_id.to_string();
            entry.attachments.push(att);
            entry.generation += 1;
            entry.generation
        };

        let pending_ref = self.pending_images.clone();
        let recalled_ref = self.recalled_ids.clone();
        let thread_key = thread_id.to_string();
        let account_id = self.account_id.clone();
        let partner_id = self.partner_id.clone();
        let debounce_ms = self.image_caption_debounce_ms;

        tokio::spawn(async move {
            tokio::select! {
                () = ctx.cancel.cancelled() => return,
                () = tokio::time::sleep(Duration::from_millis(debounce_ms)) => {}
            }
            let ready = {
                let mut guard = pending_ref.lock().await;
                if guard
                    .get(&thread_key)
                    .is_some_and(|e| e.generation == generation)
                {
                    guard.remove(&thread_key)
                } else {
                    None
                }
            };
            let Some(entry) = ready else {
                return;
            };
            let recalled = recalled_ref
                .lock()
                .map(|s| s.contains(&entry.message_id))
                .unwrap_or(false);
            if recalled || entry.attachments.is_empty() {
                return;
            }
            let inbound = InboundMessage {
                channel_id: "agent_wechat".to_string(),
                account_id,
                partner_id,
                sender_id: entry.sender_id,
                conversation_id: entry.thread_id,
                thread_id: None,
                message_id: entry.message_id,
                content: MessageContent::text(default_image_prompt(&quote_prefix)),
                timestamp: now_unix_secs(),
                is_group: entry.is_group,
                metadata: sanitize_metadata(json!({
                    "protocol": "agent_wechat",
                    "input_modality": "image",
                })),
            }
            .with_attachments(entry.attachments);
            let _ = ctx.inbound_tx.send(inbound).await;
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn build_inbound(
        &self,
        message_id: &str,
        sender_id: &str,
        thread_id: &str,
        is_group: bool,
        text: String,
        input_modality: &str,
        attachments: Vec<ChannelAttachment>,
    ) -> InboundMessage {
        InboundMessage {
            channel_id: "agent_wechat".to_string(),
            account_id: self.account_id.clone(),
            partner_id: self.partner_id.clone(),
            sender_id: sender_id.to_string(),
            conversation_id: thread_id.to_string(),
            thread_id: None,
            message_id: message_id.to_string(),
            content: MessageContent::text(text),
            timestamp: now_unix_secs(),
            is_group,
            metadata: sanitize_metadata(json!({
                "protocol": "agent_wechat",
                "input_modality": input_modality,
            })),
        }
        .with_attachments(attachments)
    }
}

fn default_image_prompt(quote_prefix: &str) -> String {
    format!(
        "{quote_prefix}请识别图片中的题目、公式或学习笔记内容，结合知识库逐步讲解解题思路与关键知识点。"
    )
}

fn format_quote_prefix(msg: &Value) -> String {
    let Some(quote) = msg.get("quote").filter(|v| v.is_object()) else {
        return String::new();
    };
    let q_body = quote
        .get("body")
        .or_else(|| quote.pointer("/embeddedLink/title"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim();
    if q_body.is_empty() {
        String::new()
    } else {
        let clipped: String = q_body.chars().take(300).collect();
        format!("[引用消息: {clipped}]\n")
    }
}

/// Parse one SSE event block into `(cursor, event_kind, event_data)`.
fn parse_sse_frame(
    raw_event_type: &str,
    raw_id: &str,
    raw_data: &str,
) -> Option<(String, String, Value)> {
    let parsed: Value = serde_json::from_str(raw_data.trim()).ok()?;
    let cursor = parsed
        .get("cursor")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(raw_id)
        .to_string();
    let kind = parsed
        .get("kind")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(raw_event_type)
        .to_string();
    let data = parsed.get("data").cloned().unwrap_or(parsed);
    if kind.is_empty() {
        None
    } else {
        Some((cursor, kind, data))
    }
}

impl ChannelAdapter for AgentWechatAdapter {
    fn channel_type(&self) -> &'static str {
        "agent_wechat"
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
            reply_message: true,
            streaming: false,
            group_chat: true,
            max_text_len: 4000,
            stream_edit_interval_ms: 1_000,
        }
    }

    fn is_long_lived(&self) -> bool {
        true
    }

    fn run(&self, ctx: AdapterContext) -> BoxFuture<'_, Result<(), PartnerError>> {
        Box::pin(async move {
            let account_id = self.resolve_active_account().await?;
            let status = self.client.get_account_status(&account_id).await?;
            if status.authentication.eq_ignore_ascii_case("logged_out")
                || status.connection.eq_ignore_ascii_case("auth_required")
            {
                ctx.set_setup_state(
                    "action_required",
                    format!(
                        "WeChat account `{account_id}` on wx serve requires QR login. Use Partner Settings or `wx auth login`."
                    ),
                    None,
                );
            }

            let saved_cursor = self.load_cursor();
            let resp = tokio::select! {
                () = ctx.cancel.cancelled() => return Ok(()),
                res = self.client.open_event_stream(&account_id, saved_cursor.as_deref()) => res?,
            };

            ctx.mark_connected();
            if self.require_allowlist && self.allow_from.is_empty() {
                ctx.set_setup_state(
                    "action_required",
                    "Connected to wx serve. Add your WeChat ID (`wxid_*`) to `allow_from` to authorize commands.",
                    None,
                );
            } else {
                ctx.set_setup_state(
                    "connected",
                    format!("Connected to wx serve account `{account_id}`."),
                    None,
                );
            }

            let consumer_name = format!("deeptutor-{}", self.partner_id);
            let mut byte_stream = resp.bytes_stream();
            let mut line_buf = String::new();
            let mut cur_event = String::new();
            let mut cur_id = String::new();
            let mut cur_data = String::new();

            loop {
                let next_chunk = tokio::select! {
                    () = ctx.cancel.cancelled() => return Ok(()),
                    chunk = byte_stream.next() => chunk,
                };
                let Some(chunk_res) = next_chunk else {
                    return Err(PartnerError::Channel(
                        "agent_wechat SSE stream closed".into(),
                    ));
                };
                let bytes = chunk_res?;
                line_buf.push_str(&String::from_utf8_lossy(&bytes));

                while let Some(nl_pos) = line_buf.find('\n') {
                    let line = line_buf[..nl_pos].trim_end_matches('\r').to_string();
                    line_buf.drain(..=nl_pos);

                    if line.is_empty() {
                        if !cur_data.trim().is_empty()
                            && let Some((cursor, kind, data)) =
                                parse_sse_frame(&cur_event, &cur_id, &cur_data)
                        {
                            ctx.touch_event();
                            self.handle_sse_event(&account_id, &kind, &data, &ctx).await;
                            if !cursor.is_empty() {
                                self.save_cursor(&cursor);
                                let _ = self
                                    .client
                                    .ack_cursor(&account_id, &consumer_name, &cursor)
                                    .await;
                            }
                        }
                        cur_event.clear();
                        cur_id.clear();
                        cur_data.clear();
                        continue;
                    }

                    if line.starts_with(':') {
                        // SSE keepalive comment
                        continue;
                    }
                    if let Some(ev) = line.strip_prefix("event:") {
                        cur_event = ev.trim().to_string();
                    } else if let Some(id) = line.strip_prefix("id:") {
                        cur_id = id.trim().to_string();
                    } else if let Some(data) = line.strip_prefix("data:") {
                        if !cur_data.is_empty() {
                            cur_data.push('\n');
                        }
                        cur_data.push_str(data.trim_start());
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
            let account_id = self.resolve_active_account().await?;
            let idemp_key = format!("dt-{}", Uuid::new_v4().simple());

            // 1. Structured media attachment delivery (voice / image / file / video).
            if let Some(att) = message.attachment() {
                let path = Path::new(&att.local_path);
                let source_id = self
                    .client
                    .upload_file(&account_id, path, &att.filename, &att.mime_type)
                    .await?;
                let send_kind = match att.kind {
                    AttachmentKind::Audio => "voice",
                    AttachmentKind::Image => "image",
                    AttachmentKind::Video => "video",
                    AttachmentKind::File | AttachmentKind::ArticleMarkdown => "file",
                };
                let sent_id = self
                    .client
                    .send_media(
                        &account_id,
                        &message.conversation_id,
                        send_kind,
                        &source_id,
                        &idemp_key,
                    )
                    .await?;
                return Ok(MessageReceipt {
                    channel_id: "agent_wechat".to_string(),
                    conversation_id: message.conversation_id,
                    message_id: sent_id,
                    sent_at: now_unix_secs(),
                });
            }

            // 2. Direct `MessageContent` media variants or plain text.
            match &message.content {
                MessageContent::Audio { file_id, .. } => {
                    let path = Path::new(file_id);
                    let fname = path
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("reply.mp3");
                    let source_id = self
                        .client
                        .upload_file(&account_id, path, fname, infer_mime_from_path(path))
                        .await?;
                    let sent_id = self
                        .client
                        .send_media(
                            &account_id,
                            &message.conversation_id,
                            "voice",
                            &source_id,
                            &idemp_key,
                        )
                        .await?;
                    Ok(MessageReceipt {
                        channel_id: "agent_wechat".to_string(),
                        conversation_id: message.conversation_id,
                        message_id: sent_id,
                        sent_at: now_unix_secs(),
                    })
                }
                MessageContent::Image { file_id, .. } => {
                    let path = Path::new(file_id);
                    let fname = path
                        .file_name()
                        .and_then(|s| s.to_str())
                        .unwrap_or("image.png");
                    let source_id = self
                        .client
                        .upload_file(&account_id, path, fname, infer_mime_from_path(path))
                        .await?;
                    let sent_id = self
                        .client
                        .send_media(
                            &account_id,
                            &message.conversation_id,
                            "image",
                            &source_id,
                            &idemp_key,
                        )
                        .await?;
                    Ok(MessageReceipt {
                        channel_id: "agent_wechat".to_string(),
                        conversation_id: message.conversation_id,
                        message_id: sent_id,
                        sent_at: now_unix_secs(),
                    })
                }
                MessageContent::File {
                    file_id,
                    name,
                    mime,
                } => {
                    let path = Path::new(file_id);
                    let mime_str = mime
                        .as_deref()
                        .unwrap_or_else(|| infer_mime_from_path(path));
                    let source_id = self
                        .client
                        .upload_file(&account_id, path, name, mime_str)
                        .await?;
                    let sent_id = self
                        .client
                        .send_media(
                            &account_id,
                            &message.conversation_id,
                            "file",
                            &source_id,
                            &idemp_key,
                        )
                        .await?;
                    Ok(MessageReceipt {
                        channel_id: "agent_wechat".to_string(),
                        conversation_id: message.conversation_id,
                        message_id: sent_id,
                        sent_at: now_unix_secs(),
                    })
                }
                _ => {
                    let text = message.content.as_text();
                    let sent_id = self
                        .client
                        .send_text(
                            &account_id,
                            &message.conversation_id,
                            &text,
                            message.reply_to.as_deref(),
                            &idemp_key,
                        )
                        .await?;
                    Ok(MessageReceipt {
                        channel_id: "agent_wechat".to_string(),
                        conversation_id: message.conversation_id,
                        message_id: sent_id,
                        sent_at: now_unix_secs(),
                    })
                }
            }
        })
    }
}

pub struct AgentWechatAdapterFactory;

impl AdapterFactory for AgentWechatAdapterFactory {
    fn channel_type(&self) -> &'static str {
        "agent_wechat"
    }

    fn build(
        &self,
        config: &ChannelAccountConfig,
    ) -> Result<Arc<dyn ChannelAdapter>, PartnerError> {
        Ok(Arc::new(AgentWechatAdapter::from_config(config)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_hub_url_security_policy() {
        assert_eq!(
            validate_hub_url("http://127.0.0.1:6174/").unwrap(),
            "http://127.0.0.1:6174"
        );
        assert!(validate_hub_url("http://localhost:6174").is_ok());
        assert!(validate_hub_url("http://agent-wechat:6174").is_ok());
        assert!(validate_hub_url("http://192.168.1.20:6174").is_ok());
        assert!(validate_hub_url("https://wx.example.com").is_ok());
        assert!(validate_hub_url("http://8.8.8.8:6174").is_err());
        assert!(validate_hub_url("ftp://127.0.0.1:6174").is_err());
    }

    #[test]
    fn sanitizes_untrusted_filenames() {
        assert_eq!(
            sanitize_filename("../../etc/passwd", "fallback.bin"),
            "passwd"
        );
        assert_eq!(
            sanitize_filename("高三数学:导数?复习.pdf", "fallback.pdf"),
            "高三数学_导数_复习.pdf"
        );
        assert_eq!(sanitize_filename("...", "fallback.bin"), "fallback.bin");
        assert!(is_kb_document_filename("人教版数学必修一.pdf"));
        assert!(!is_kb_document_filename("malware.exe"));
    }
}
