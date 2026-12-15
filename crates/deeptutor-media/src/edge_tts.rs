//! Native Microsoft Edge Read-Aloud WSS TTS implementation matching
//! `deeptutor/services/voice/adapters/edge.py`.
//!
//! Uses direct WebSocket synthesis over `tokio-tungstenite` (zero Python / `edge-tts` dependency):
//! - Computes `Sec-MS-GEC` SHA-256 token from 5-minute quantized Windows FileTime ticks
//! - Streams `speech.config` + XML-escaped SSML (`<prosody rate="...">`)
//! - Strips 2-byte big-endian binary frame headers on `Path:audio` chunks into raw MP3 bytes.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as TungMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use uuid::Uuid;

use crate::MediaError;

pub const EDGE_DEFAULT_VOICE: &str = "zh-CN-XiaoxiaoNeural";
pub const TRUSTED_CLIENT_TOKEN: &str = "6A5AA1D4EAFF4E9FB37E23D68491D6F4";
const CHROMIUM_FULL_VERSION: &str = "130.0.2849.68";
const SEC_MS_GEC_VERSION: &str = "1-130.0.2849.68";
const EDGE_WSS_BASE: &str =
    "wss://speech.platform.bing.com/consumer/speech/synthesize/readaloud/edge/v1";
const EDGE_VOICES_URL: &str =
    "https://speech.platform.bing.com/consumer/speech/synthesize/readaloud/voices/list";
const WIN_EPOCH_SECS: u64 = 11_644_473_600;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EdgeVoiceInfo {
    pub id: String,
    pub label: String,
    pub languages: Vec<String>,
}

/// Map a 0.5–2.0 speed multiplier onto Edge TTS signed percentage (exact parity with `edge.py`).
pub fn edge_rate(speed: Option<f64>) -> Result<String, MediaError> {
    let Some(s) = speed else {
        return Ok("+0%".to_string());
    };
    if !s.is_finite() || !(0.5..=2.0).contains(&s) {
        return Err(MediaError::InvalidInput(
            "Edge speech speed must be between 0.5 and 2.".to_string(),
        ));
    }
    let pct = ((s - 1.0) * 100.0).round() as i64;
    Ok(format!("{pct:+}%"))
}

/// Generate the `Sec-MS-GEC` SHA-256 token from a Unix timestamp (seconds).
pub fn generate_sec_ms_gec(unix_secs: u64) -> String {
    let win_secs = unix_secs.saturating_add(WIN_EPOCH_SECS);
    let quantized = win_secs - (win_secs % 300);
    let ticks = u128::from(quantized) * 10_000_000u128;
    let payload = format!("{ticks}{TRUSTED_CLIENT_TOKEN}");
    let digest = Sha256::digest(payload.as_bytes());
    let mut hex = String::with_capacity(64);
    for b in digest {
        hex.push_str(&format!("{b:02X}"));
    }
    hex
}

fn xml_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c if c.is_control() && c != '\n' && c != '\r' && c != '\t' => {}
            c => out.push(c),
        }
    }
    out
}

fn build_ssml(text: &str, voice: &str, rate: &str) -> String {
    format!(
        "<speak version='1.0' xmlns='http://www.w3.org/2001/10/synthesis' xml:lang='en-US'>\
         <voice name='{}'><prosody pitch='+0Hz' rate='{}' volume='+0%'>{}</prosody></voice>\
         </speak>",
        xml_escape(voice),
        xml_escape(rate),
        xml_escape(text),
    )
}

/// Synthesize `text` into MP3 bytes using Edge's Read-Aloud WebSocket protocol.
/// Respects `DEEPTUTOR_EDGE_TTS_WSS_URL` env override for local/mock testing.
pub async fn synthesize_edge_mp3(
    text: &str,
    voice: Option<&str>,
    speed: Option<f64>,
) -> Result<(Vec<u8>, &'static str), MediaError> {
    let env_url = std::env::var("DEEPTUTOR_EDGE_TTS_WSS_URL")
        .ok()
        .filter(|s| !s.trim().is_empty());
    synthesize_edge_mp3_with_url(env_url.as_deref(), text, voice, speed).await
}

/// Synthesize `text` into MP3 bytes against an optional explicit WSS endpoint override.
pub async fn synthesize_edge_mp3_with_url(
    wss_url_override: Option<&str>,
    text: &str,
    voice: Option<&str>,
    speed: Option<f64>,
) -> Result<(Vec<u8>, &'static str), MediaError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(MediaError::InvalidInput(
            "Text cannot be empty.".to_string(),
        ));
    }
    let resolved_voice = voice
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(EDGE_DEFAULT_VOICE);
    let rate = edge_rate(speed)?;
    let conn_id = Uuid::new_v4().simple().to_string();
    let now_secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let gec = generate_sec_ms_gec(now_secs);

    let base = wss_url_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(EDGE_WSS_BASE);
    let sep = if base.contains('?') { "&" } else { "?" };
    let url = format!(
        "{base}{sep}TrustedClientToken={TRUSTED_CLIENT_TOKEN}&Sec-MS-GEC={gec}&Sec-MS-GEC-Version={SEC_MS_GEC_VERSION}&ConnectionId={conn_id}"
    );

    let mut req = url
        .as_str()
        .into_client_request()
        .map_err(|e| MediaError::WebSocket(format!("invalid wss url: {e}")))?;
    let headers = req.headers_mut();
    headers.insert("Pragma", "no-cache".parse().unwrap());
    headers.insert("Cache-Control", "no-cache".parse().unwrap());
    headers.insert(
        "Origin",
        "chrome-extension://jdiccldimpdaibmpdkjnbmckianbfold"
            .parse()
            .unwrap(),
    );
    headers.insert(
        "User-Agent",
        format!(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/{CHROMIUM_FULL_VERSION} Safari/537.36 Edg/{CHROMIUM_FULL_VERSION}"
        )
        .parse()
        .unwrap(),
    );

    let (ws_stream, _) = tokio::time::timeout(Duration::from_secs(20), connect_async(req))
        .await
        .map_err(|_| MediaError::Provider("Edge TTS WebSocket handshake timed out.".to_string()))?
        .map_err(|e| MediaError::WebSocket(format!("Edge TTS connect failed: {e}")))?;

    let (mut sink, mut stream) = ws_stream.split();
    let ts = format!("{now_secs}");

    let config_msg = format!(
        "X-Timestamp:{ts}\r\n\
         Content-Type:application/json; charset=utf-8\r\n\
         Path:speech.config\r\n\r\n\
         {{\"context\":{{\"synthesis\":{{\"audio\":{{\"metadataoptions\":{{\"sentenceBoundaryEnabled\":\"false\",\"wordBoundaryEnabled\":\"false\"}},\"outputFormat\":\"audio-24khz-48kbitrate-mono-mp3\"}}}}}}}}\r\n"
    );
    sink.send(TungMessage::Text(config_msg.into()))
        .await
        .map_err(|e| MediaError::WebSocket(format!("send config failed: {e}")))?;

    let req_id = Uuid::new_v4().simple().to_string();
    let ssml = build_ssml(trimmed, resolved_voice, &rate);
    let ssml_msg = format!(
        "X-RequestId:{req_id}\r\n\
         Content-Type:application/ssml+xml\r\n\
         X-Timestamp:{ts}\r\n\
         Path:ssml\r\n\r\n\
         {ssml}"
    );
    sink.send(TungMessage::Text(ssml_msg.into()))
        .await
        .map_err(|e| MediaError::WebSocket(format!("send ssml failed: {e}")))?;

    let mut audio: Vec<u8> = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);

    loop {
        let next = tokio::time::timeout_at(deadline, stream.next()).await;
        let Ok(item) = next else {
            return Err(MediaError::Provider(
                "Edge TTS synthesis stream timed out.".to_string(),
            ));
        };
        let Some(frame_res) = item else {
            break;
        };
        let frame =
            frame_res.map_err(|e| MediaError::WebSocket(format!("Edge TTS frame error: {e}")))?;
        match frame {
            TungMessage::Binary(bytes) => {
                if bytes.len() >= 2 {
                    let header_len = u16::from_be_bytes([bytes[0], bytes[1]]) as usize;
                    let payload_start = 2 + header_len;
                    if payload_start <= bytes.len() {
                        let hdr = String::from_utf8_lossy(&bytes[2..payload_start]);
                        if hdr.contains("Path:audio") {
                            audio.extend_from_slice(&bytes[payload_start..]);
                        }
                    }
                }
            }
            TungMessage::Text(text) => {
                if text.contains("Path:turn.end") {
                    break;
                }
            }
            TungMessage::Close(_) => break,
            _ => {}
        }
    }

    let _ = sink.close().await;
    if audio.is_empty() {
        return Err(MediaError::Provider(
            "Edge TTS returned no audio.".to_string(),
        ));
    }
    Ok((audio, "audio/mpeg"))
}

/// Fetch public Microsoft Edge neural voices list (matching `list_edge_voices` in `edge.py`).
pub async fn list_edge_voices(client: &reqwest::Client) -> Result<Vec<EdgeVoiceInfo>, MediaError> {
    let base = std::env::var("DEEPTUTOR_EDGE_VOICES_URL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| EDGE_VOICES_URL.to_string());
    let resp = client
        .get(&base)
        .query(&[("trustedclienttoken", TRUSTED_CLIENT_TOKEN)])
        .send()
        .await?;
    if !resp.status().is_success() {
        return Err(MediaError::Provider(format!(
            "Edge voices endpoint returned HTTP {}",
            resp.status()
        )));
    }
    let rows: Vec<Value> = resp.json().await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let Some(short_name) = row.get("ShortName").and_then(Value::as_str) else {
            continue;
        };
        let Some(locale) = row.get("Locale").and_then(Value::as_str) else {
            continue;
        };
        let gender = row.get("Gender").and_then(Value::as_str).unwrap_or("");
        let label = if gender.is_empty() {
            short_name.to_string()
        } else {
            format!("{short_name} ({gender})")
        };
        out.push(EdgeVoiceInfo {
            id: short_name.to_string(),
            label,
            languages: vec![locale.to_string()],
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::extract::ws::{Message as AxumWsMsg, WebSocketUpgrade};
    use axum::routing::get;
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn computes_edge_rate_and_sec_ms_gec_deterministically() {
        assert_eq!(edge_rate(None).unwrap(), "+0%");
        assert_eq!(edge_rate(Some(1.25)).unwrap(), "+25%");
        assert_eq!(edge_rate(Some(0.75)).unwrap(), "-25%");
        assert!(edge_rate(Some(3.0)).is_err());

        let t1 = generate_sec_ms_gec(1_700_000_100);
        let t2 = generate_sec_ms_gec(1_700_000_399);
        let t3 = generate_sec_ms_gec(1_700_000_400);
        assert_eq!(t1.len(), 64);
        assert_eq!(t1, t2); // Same 5-minute window
        assert_ne!(t1, t3); // Next 5-minute window
        assert!(
            t1.chars()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_lowercase())
        );
    }

    #[tokio::test]
    async fn synthesizes_mp3_bytes_over_edge_wss_protocol() {
        let app = Router::new().route(
            "/mock-edge",
            get(|ws: WebSocketUpgrade| async move {
                ws.on_upgrade(|mut socket| async move {
                    let mut saw_config = false;
                    let mut saw_ssml = false;
                    while let Some(Ok(msg)) = socket.recv().await {
                        if let AxumWsMsg::Text(t) = msg {
                            if t.contains("Path:speech.config") {
                                saw_config = true;
                            } else if t.contains("Path:ssml") && t.contains("Hello &amp; Rust") {
                                saw_ssml = true;
                            }
                            if saw_config && saw_ssml {
                                let hdr =
                                    b"X-RequestId:123\r\nContent-Type:audio/mpeg\r\nPath:audio\r\n";
                                let mut bin = Vec::new();
                                bin.extend_from_slice(&(hdr.len() as u16).to_be_bytes());
                                bin.extend_from_slice(hdr);
                                bin.extend_from_slice(b"ID3-FAKE-MP3-BYTES");
                                let _ = socket.send(AxumWsMsg::Binary(bin.into())).await;
                                let _ = socket
                                    .send(AxumWsMsg::Text("Path:turn.end\r\n\r\n".into()))
                                    .await;
                                break;
                            }
                        }
                    }
                })
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let mock_url = format!("ws://{addr}/mock-edge");
        let (audio, mime) = synthesize_edge_mp3_with_url(
            Some(&mock_url),
            "Hello & Rust",
            Some("en-US-AriaNeural"),
            Some(1.1),
        )
        .await
        .unwrap();
        assert_eq!(mime, "audio/mpeg");
        assert_eq!(audio, b"ID3-FAKE-MP3-BYTES");
    }
}
