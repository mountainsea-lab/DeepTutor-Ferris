//! Native Rust YouTube transcript fetcher (part of `M-12`), replacing
//! Python's `youtube-transcript-api`.
//!
//! Fetches the watch page (or configurable base URL), extracts `captionTracks`
//! from `ytInitialPlayerResponse`, selects the best matching language track
//! (preferring manual captions over auto-generated ASR), fetches timedtext XML
//! or JSON3, and returns normalized `{ start, duration, text }` cues.

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::MediaError;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TranscriptCue {
    pub start: f64,
    pub duration: f64,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TranscriptResult {
    pub video_id: String,
    pub language: String,
    pub is_auto_generated: bool,
    pub cues: Vec<TranscriptCue>,
}

fn is_valid_video_id(s: &str) -> bool {
    s.len() == 11
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Extract an 11-character YouTube video id from a URL or bare id.
pub fn extract_youtube_video_id(input: &str) -> Option<String> {
    let trimmed = input.trim();
    if is_valid_video_id(trimmed) {
        return Some(trimmed.to_string());
    }
    if let Some(pos) = trimmed.find("v=") {
        let rest = &trimmed[pos + 2..];
        let cand: String = rest
            .chars()
            .take_while(|&c| c != '&' && c != '#' && c != '/')
            .collect();
        if is_valid_video_id(&cand) {
            return Some(cand);
        }
    }
    for marker in ["youtu.be/", "/shorts/", "/embed/", "/live/"] {
        if let Some(pos) = trimmed.find(marker) {
            let rest = &trimmed[pos + marker.len()..];
            let cand: String = rest
                .chars()
                .take_while(|&c| c != '?' && c != '&' && c != '/' && c != '#')
                .collect();
            if is_valid_video_id(&cand) {
                return Some(cand);
            }
        }
    }
    None
}

/// Extract the `"captionTracks":[...]` JSON array from YouTube watch HTML.
pub fn extract_caption_tracks(html: &str) -> Option<Vec<Value>> {
    let marker = "\"captionTracks\":";
    let start = html.find(marker)? + marker.len();
    let rest = html[start..].trim_start();
    if !rest.starts_with('[') {
        return None;
    }
    let mut depth = 0usize;
    let mut in_str = false;
    let mut escape = false;
    let mut end_idx = None;
    for (i, ch) in rest.char_indices() {
        if in_str {
            if escape {
                escape = false;
            } else if ch == '\\' {
                escape = true;
            } else if ch == '"' {
                in_str = false;
            }
            continue;
        }
        match ch {
            '"' => in_str = true,
            '[' => depth += 1,
            ']' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    end_idx = Some(i + 1);
                    break;
                }
            }
            _ => {}
        }
    }
    let slice = &rest[..end_idx?];
    serde_json::from_str::<Vec<Value>>(slice).ok()
}

fn decode_entities(raw: &str) -> String {
    let step = raw
        .replace("&amp;", "&")
        .replace("&#39;", "'")
        .replace("&apos;", "'")
        .replace("&quot;", "\"")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&#10;", " ")
        .replace('\n', " ");
    step.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn attr_f64(tag_attrs: &str, name: &str) -> Option<f64> {
    let needle = format!("{name}=\"");
    let start = tag_attrs.find(&needle)? + needle.len();
    let end = tag_attrs[start..].find('"')?;
    tag_attrs[start..start + end].parse::<f64>().ok()
}

/// Parse YouTube timedtext XML (`<text start="..." dur="...">...`) or JSON3 captions into cues.
pub fn parse_caption_body(body: &str) -> Vec<TranscriptCue> {
    let trimmed = body.trim();
    if trimmed.starts_with('{')
        && let Ok(val) = serde_json::from_str::<Value>(trimmed)
        && let Some(events) = val.get("events").and_then(Value::as_array)
    {
        let mut out = Vec::new();
        for ev in events {
            let start = ev.get("tStartMs").and_then(Value::as_f64).unwrap_or(0.0) / 1000.0;
            let duration = ev.get("dDurationMs").and_then(Value::as_f64).unwrap_or(0.0) / 1000.0;
            let mut text = String::new();
            if let Some(segs) = ev.get("segs").and_then(Value::as_array) {
                for s in segs {
                    if let Some(u) = s.get("utf8").and_then(Value::as_str) {
                        text.push_str(u);
                    }
                }
            }
            let cleaned = decode_entities(&text);
            if !cleaned.is_empty() {
                out.push(TranscriptCue {
                    start,
                    duration,
                    text: cleaned,
                });
            }
        }
        return out;
    }

    let mut cues = Vec::new();
    let mut rest = trimmed;
    while let Some(pos) = rest.find("<text ") {
        let after = &rest[pos + 6..];
        let Some(gt) = after.find('>') else {
            break;
        };
        let attrs = &after[..gt];
        let body_after = &after[gt + 1..];
        let Some(close) = body_after.find("</text>") else {
            break;
        };
        let raw_text = &body_after[..close];
        rest = &body_after[close + 7..];

        let cleaned = decode_entities(raw_text);
        if cleaned.is_empty() {
            continue;
        }
        let start = attr_f64(attrs, "start").unwrap_or(0.0);
        let duration = attr_f64(attrs, "dur").unwrap_or(0.0);
        cues.push(TranscriptCue {
            start,
            duration,
            text: cleaned,
        });
    }
    cues
}

fn select_best_track<'a>(tracks: &'a [Value], preferred: &[String]) -> Option<&'a Value> {
    let score = |track: &Value| -> (usize, usize) {
        let code = track
            .get("languageCode")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_ascii_lowercase();
        let is_asr = usize::from(track.get("kind").and_then(Value::as_str) == Some("asr"));
        for (rank, pref) in preferred.iter().enumerate() {
            let p = pref.to_ascii_lowercase();
            if code == p {
                return (rank * 2, is_asr);
            }
            if code.starts_with(&format!("{p}-")) || p.starts_with(&format!("{code}-")) {
                return (rank * 2 + 1, is_asr);
            }
        }
        (preferred.len() * 2 + 10, is_asr)
    };
    tracks.iter().min_by_key(|t| score(t))
}

/// Fetch normalized transcript cues for a YouTube video id or URL.
pub async fn fetch_youtube_transcript(
    client: &reqwest::Client,
    video_or_url: &str,
    preferred_languages: &[String],
) -> Result<TranscriptResult, MediaError> {
    let env_base = std::env::var("DEEPTUTOR_YOUTUBE_BASE_URL")
        .ok()
        .filter(|s| !s.trim().is_empty());
    fetch_youtube_transcript_with_base(
        client,
        env_base.as_deref(),
        video_or_url,
        preferred_languages,
    )
    .await
}

/// Fetch normalized transcript cues using an optional explicit YouTube base URL override.
pub async fn fetch_youtube_transcript_with_base(
    client: &reqwest::Client,
    base_url_override: Option<&str>,
    video_or_url: &str,
    preferred_languages: &[String],
) -> Result<TranscriptResult, MediaError> {
    let video_id = extract_youtube_video_id(video_or_url).ok_or_else(|| {
        MediaError::InvalidInput(format!("Invalid YouTube video: {video_or_url}"))
    })?;
    let base = base_url_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("https://www.youtube.com");
    let watch_url = format!("{}/watch?v={video_id}", base.trim_end_matches('/'));

    let html = client
        .get(&watch_url)
        .header(
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/130.0.0.0 Safari/537.36",
        )
        .header("Accept-Language", "en-US,en;q=0.9")
        .send()
        .await?
        .text()
        .await?;

    let tracks = extract_caption_tracks(&html)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| {
            MediaError::Provider("No caption tracks available for video.".to_string())
        })?;

    let prefs = if preferred_languages.is_empty() {
        vec!["en".to_string(), "zh".to_string()]
    } else {
        preferred_languages.to_vec()
    };
    let track = select_best_track(&tracks, &prefs)
        .ok_or_else(|| MediaError::Provider("No matching caption track.".to_string()))?;
    let cap_url = track
        .get("baseUrl")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| MediaError::Provider("Caption track missing baseUrl.".to_string()))?;
    let lang = track
        .get("languageCode")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let is_auto = track.get("kind").and_then(Value::as_str) == Some("asr");

    let cap_body = client.get(cap_url).send().await?.text().await?;
    let cues = parse_caption_body(&cap_body);
    if cues.is_empty() {
        return Err(MediaError::Provider(
            "Caption track contained no cues.".to_string(),
        ));
    }
    Ok(TranscriptResult {
        video_id,
        language: lang,
        is_auto_generated: is_auto,
        cues,
    })
}

#[cfg(test)]
mod tests {
    use axum::Router;
    use axum::routing::get;
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn extracts_video_ids_and_parses_timedtext_xml_and_json3() {
        assert_eq!(
            extract_youtube_video_id("https://www.youtube.com/watch?v=dQw4w9WgXcQ&t=12s"),
            Some("dQw4w9WgXcQ".to_string())
        );
        assert_eq!(
            extract_youtube_video_id("https://youtu.be/dQw4w9WgXcQ"),
            Some("dQw4w9WgXcQ".to_string())
        );

        let xml = r#"<transcript><text start="1.5" dur="2.25">Hello &amp; welcome</text><text start="4.0" dur="1.5">Let&#39;s learn Rust</text></transcript>"#;
        let cues = parse_caption_body(xml);
        assert_eq!(cues.len(), 2);
        assert_eq!(cues[0].text, "Hello & welcome");
        assert_eq!(cues[1].text, "Let's learn Rust");

        let json3 = r#"{"events":[{"tStartMs":1200,"dDurationMs":2000,"segs":[{"utf8":"Intro "},{"utf8":"slide"}]}]}"#;
        let cues3 = parse_caption_body(json3);
        assert_eq!(cues3.len(), 1);
        assert_eq!(cues3[0].text, "Intro slide");
        assert!((cues3[0].start - 1.2).abs() < 1e-6);
    }

    #[tokio::test]
    async fn fetches_preferred_manual_caption_track_end_to_end() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cap_en = format!("http://{addr}/timedtext-en");
        let cap_zh = format!("http://{addr}/timedtext-zh");

        let html = format!(
            r#"<html><script>var ytInitialPlayerResponse = {{"captions":{{"playerCaptionsTracklistRenderer":{{"captionTracks":[{{"baseUrl":"{cap_en}","languageCode":"en","kind":"asr"}},{{"baseUrl":"{cap_zh}","languageCode":"zh-Hans"}}]}}}}}};</script></html>"#
        );

        let app = Router::new()
            .route(
                "/watch",
                get(move || {
                    let h = html.clone();
                    async move { h }
                }),
            )
            .route(
                "/timedtext-zh",
                get(|| async {
                    r#"<transcript><text start="0.0" dur="3.0">你好 Rust</text></transcript>"#
                }),
            );
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let base_url = format!("http://{addr}");
        let res = fetch_youtube_transcript_with_base(
            &client,
            Some(&base_url),
            "dQw4w9WgXcQ",
            &["zh".to_string()],
        )
        .await
        .unwrap();
        assert_eq!(res.language, "zh-Hans");
        assert!(!res.is_auto_generated);
        assert_eq!(res.cues.len(), 1);
        assert_eq!(res.cues[0].text, "你好 Rust");
    }
}
