//! Native Rust replacement for backlog module `M-12`:
//! - **Edge TTS** (`edge_tts`): direct Microsoft Edge Read-Aloud WebSocket protocol
//!   (with Sec-MS-GEC DRM token, SSML synthesis, binary audio framing, and voice listing)
//! - **YouTube Transcript Fetcher** (`youtube_transcript`): pure-Rust `captionTracks`
//!   extractor and timedtext XML / JSON3 cue normalizer.

pub mod edge_tts;
pub mod youtube_transcript;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum MediaError {
    #[error("Invalid parameter: {0}")]
    InvalidInput(String),
    #[error("HTTP error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("WebSocket error: {0}")]
    WebSocket(String),
    #[error("Upstream provider error: {0}")]
    Provider(String),
}
